"""
verify_events.py — Verify whether `origin` and `ctx_*` columns justify their
place in the events table, and whether the causal layer (ctx_parent_id) is real.

Run once over the full corpus:

    python verify_events.py /path/to/corpus_root

Outputs:
  - verify_events_report.json  (full report)
  - verify_events.sqlite       (ctx_id / parent_id index, kept for further queries)
  - one-page summary on stdout with a verdict per column

Assumptions:
  - corpus_root is a directory containing one or more folders
  - each folder contains JSONL files (.jsonl or .jsonl.txt)
  - sibling .json / .csv files are ignored (they are cross-checks, not a source of truth)

Results : 
  - I dropped the ctx_user_id, origin columns (keep them in the payload)
  - Indexing event_type column (except state_changed > 96% of rows)
"""

import argparse
import json
import sqlite3
import sys
from collections import Counter
from pathlib import Path


def extract_fields(obj):
    """
    Extract only the fields the verifier needs.

    Returns (event_type, origin, ctx_id, ctx_parent, ctx_user,
            entity_ids, entity_form)

    entity_ids: frozenset of entity_ids the event refers to (empty if none)
    entity_form: one of "single", "list", "none"
    """
    et = obj.get("event_type")
    origin = obj.get("origin")
    ctx = obj.get("context") or {}
    ctx_id = ctx.get("id")
    ctx_parent = ctx.get("parent_id")
    ctx_user = ctx.get("user_id")
    data = obj.get("data") or {}

    eids = set()
    eform = "none"

    v = data.get("entity_id")
    if isinstance(v, str) and v:
        eids.add(v); eform = "single"
    elif isinstance(v, list):
        for x in v:
            if isinstance(x, str) and x:
                eids.add(x)
        if eids:
            eform = "list"

    if eform == "none":
        sd = data.get("service_data")
        if isinstance(sd, dict):
            v = sd.get("entity_id")
            if isinstance(v, str) and v:
                eids.add(v); eform = "single"
            elif isinstance(v, list):
                for x in v:
                    if isinstance(x, str) and x:
                        eids.add(x)
                if eids:
                    eform = "list"

    return et, origin, ctx_id, ctx_parent, ctx_user, frozenset(eids), eform


def iter_jsonl_files(root: Path):
    for p in sorted(root.rglob("*")):
        if not p.is_file():
            continue
        n = p.name
        if n.endswith(".jsonl") or n.endswith(".jsonl.txt"):
            yield p


def open_db(path: Path) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        path.unlink()
    conn = sqlite3.connect(str(path))
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.executescript("""
        CREATE TABLE ctx_occurrences (
            ctx_id TEXT NOT NULL,
            folder TEXT NOT NULL,
            file   TEXT NOT NULL,
            PRIMARY KEY (ctx_id, folder, file)
        );
        CREATE TABLE parent_occurrences (
            parent_id TEXT NOT NULL,
            folder    TEXT NOT NULL,
            file      TEXT NOT NULL,
            cnt       INTEGER NOT NULL,
            PRIMARY KEY (parent_id, folder, file)
        );
    """)
    return conn


def process_file(path: Path, folder: str, conn: sqlite3.Connection):
    ctx_id_count = Counter()
    ctx_id_entity = {}          # ctx_id -> frozenset(entity_ids) or "<MULTI>"
    parent_count = Counter()
    event_types = Counter()
    origins = Counter()
    user_ids = Counter()
    entities = Counter()
    entity_forms = Counter()

    events = parse_errors = 0
    events_with_ctx = events_with_parent = events_with_user = 0

    with path.open("r", encoding="utf-8-sig", errors="replace") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
            except json.JSONDecodeError:
                parse_errors += 1
                continue
            if not isinstance(obj, dict):
                parse_errors += 1
                continue

            et, origin, ctx_id, ctx_parent, ctx_user, eids, eform = extract_fields(obj)
            events += 1
            event_types[et or "<null>"] += 1
            origins[origin or "<null>"] += 1
            user_ids[ctx_user or "<null>"] += 1
            entity_forms[eform] += 1
            for eid in eids:
                entities[eid] += 1

            if ctx_id:
                events_with_ctx += 1
                ctx_id_count[ctx_id] += 1
                prev = ctx_id_entity.get(ctx_id)
                if prev is None:
                    ctx_id_entity[ctx_id] = eids
                elif prev != eids:
                    ctx_id_entity[ctx_id] = "<MULTI>"

            if ctx_parent:
                events_with_parent += 1
                parent_count[ctx_parent] += 1

            if ctx_user:
                events_with_user += 1

    ctx_ids_in_file = set(ctx_id_count.keys())
    resolved_within = sum(c for pid, c in parent_count.items() if pid in ctx_ids_in_file)

    dup_total = sum(1 for _, c in ctx_id_count.items() if c > 1)
    dup_same = dup_multi = dup_no_entity = 0
    for cid, c in ctx_id_count.items():
        if c <= 1:
            continue
        v = ctx_id_entity[cid]
        if v == "<MULTI>":
            dup_multi += 1
        elif v == frozenset():
            dup_no_entity += 1
        else:
            dup_same += 1

    if ctx_ids_in_file:
        conn.executemany(
            "INSERT OR IGNORE INTO ctx_occurrences(ctx_id, folder, file) VALUES (?,?,?)",
            [(cid, folder, path.name) for cid in ctx_ids_in_file],
        )
    if parent_count:
        conn.executemany(
            "INSERT OR REPLACE INTO parent_occurrences(parent_id, folder, file, cnt) VALUES (?,?,?,?)",
            [(pid, folder, path.name, c) for pid, c in parent_count.items()],
        )
    conn.commit()

    return {
        "folder": folder,
        "file": path.name,
        "events": events,
        "parse_errors": parse_errors,
        "events_with_ctx_id": events_with_ctx,
        "events_with_parent_id": events_with_parent,
        "events_with_user_id": events_with_user,
        "distinct_ctx_ids": len(ctx_ids_in_file),
        "ctx_id_dups_total": dup_total,
        "ctx_id_dups_same_entity": dup_same,
        "ctx_id_dups_multi_entity": dup_multi,
        "ctx_id_dups_no_entity": dup_no_entity,
        "parent_nonnull_occ": sum(parent_count.values()),
        "parent_within_file_resolved_occ": resolved_within,
        "event_types": event_types,
        "origins": origins,
        "user_ids": user_ids,
        "entities": entities,
        "entity_forms": entity_forms,
    }


def run_sql_checks(conn: sqlite3.Connection):
    cur = conn.cursor()
    total_parent = cur.execute(
        "SELECT COALESCE(SUM(cnt), 0) FROM parent_occurrences"
    ).fetchone()[0]

    def scalar(sql):
        return cur.execute(sql).fetchone()[0]

    same_file = scalar("""
        SELECT COALESCE(SUM(p.cnt), 0) FROM parent_occurrences p
        WHERE EXISTS (SELECT 1 FROM ctx_occurrences c
                      WHERE c.ctx_id = p.parent_id
                        AND c.folder = p.folder AND c.file = p.file)
    """)
    same_folder_diff = scalar("""
        SELECT COALESCE(SUM(p.cnt), 0) FROM parent_occurrences p
        WHERE EXISTS (SELECT 1 FROM ctx_occurrences c
                      WHERE c.ctx_id = p.parent_id
                        AND c.folder = p.folder AND c.file != p.file)
    """)
    cross_folder = scalar("""
        SELECT COALESCE(SUM(p.cnt), 0) FROM parent_occurrences p
        WHERE EXISTS (SELECT 1 FROM ctx_occurrences c
                      WHERE c.ctx_id = p.parent_id
                        AND c.folder != p.folder)
    """)
    resolved_any = scalar("""
        SELECT COALESCE(SUM(p.cnt), 0) FROM parent_occurrences p
        WHERE EXISTS (SELECT 1 FROM ctx_occurrences c WHERE c.ctx_id = p.parent_id)
    """)
    unresolved = total_parent - resolved_any

    ctx_distinct = scalar("SELECT COUNT(DISTINCT ctx_id) FROM ctx_occurrences")
    ctx_multi_file = scalar("""
        SELECT COUNT(*) FROM (
            SELECT ctx_id FROM ctx_occurrences GROUP BY ctx_id HAVING COUNT(*) > 1
        )
    """)

    return {
        "parent_nonnull_occurrences": total_parent,
        "resolved_any": resolved_any,
        "resolved_any_pct": (100.0 * resolved_any / total_parent) if total_parent else 0.0,
        "resolved_same_file": same_file,
        "resolved_same_folder_diff_file": same_folder_diff,
        "resolved_cross_folder": cross_folder,
        "unresolved": unresolved,
        "unresolved_pct": (100.0 * unresolved / total_parent) if total_parent else 0.0,
        "ctx_ids_corpus_distinct": ctx_distinct,
        "ctx_ids_multi_file": ctx_multi_file,
    }


def verdicts(report):
    v = {}
    total = report["total_events"]

    origins = report["origins"]
    non_null_origin = total - origins.get("<null>", 0)
    distinct_non_null = sum(1 for k in origins if k != "<null>")

    if distinct_non_null <= 1 or non_null_origin / total < 0.5:
        v["origin"] = (
            f"DROP or fold into a derived field. "
            f"Distinct non-null values: {distinct_non_null}; "
            f"non-null share: {non_null_origin/total:.1%}. "
            f"If everything is 'LOCAL', the column is not a useful filter."
        )
    else:
        v["origin"] = (
            f"KEEP. Distinct non-null values: {distinct_non_null}; "
            f"non-null share: {non_null_origin/total:.1%}."
        )

    ctx = report["ctx_parent"]
    if ctx["parent_nonnull_occurrences"] == 0:
        v["ctx_parent_id"] = "DROP (no non-null parent_id anywhere)."
    else:
        rate = ctx["resolved_any_pct"]
        cross = ctx["resolved_same_folder_diff_file"] + ctx["resolved_cross_folder"]
        cross_share = 100.0 * cross / ctx["parent_nonnull_occurrences"]
        if rate < 50:
            v["ctx_parent_id"] = (
                f"WEAK — only {rate:.1f}% of non-null parent_ids resolve. "
                f"Causal layer is mostly imaginary (likely the parent ctx_id predates your capture)."
            )
        else:
            v["ctx_parent_id"] = (
                f"KEEP — {rate:.1f}% of non-null parent_ids resolve. "
            )
            if cross_share > 10:
                v["ctx_parent_id"] += (
                    f"Cross-file chain share {cross_share:.1f}% → causal layer needs a global context index."
                )
            else:
                v["ctx_parent_id"] += (
                    f"Cross-file chain share {cross_share:.1f}% → causal layer is mostly intra-file."
                )

    uids = report["ctx_user_id"]
    non_null_uid = total - uids.get("<null>", 0)
    if non_null_uid / total < 0.05:
        v["ctx_user_id"] = (
            f"WEAK — only {non_null_uid/total:.1%} of events have a user_id. "
            f"Consider deriving 'human vs automated' from event_type instead."
        )
    else:
        v["ctx_user_id"] = f"KEEP — {non_null_uid/total:.1%} of events have a user_id."

    if report["ctx_id_dups_total"] > 0:
        v["ctx_id"] = (
            f"KEEP. Duplicate rate confirms event_uid (hash) is necessary: "
            f"{report['ctx_id_dups_total']:,} duplicate ctx_ids within files "
            f"(same-entity {report['ctx_id_dups_same_entity']:,}, "
            f"multi-entity {report['ctx_id_dups_multi_entity']:,}, "
            f"no-entity {report['ctx_id_dups_no_entity']:,})."
        )
    else:
        v["ctx_id"] = (
            "Duplicates are rare; event_uid still needed for idempotency but "
            "the causal layer benefits less from ctx_id grouping."
        )

    return v


def print_summary(report, verdict):
    print()
    print("=" * 70)
    print("verify_events — summary")
    print("=" * 70)
    print(f"Corpus:      {report['root']}")
    print(f"Files:       {report['files_processed']}")
    print(f"Events:      {report['total_events']:,}")
    print(f"Parse errs:  {report['parse_errors']}")
    print()
    print("event_type distribution (top 10):")
    tot = report["total_events"] or 1
    for k, v in list(report["event_types"].items())[:10]:
        print(f"  {k:<30} {v:>14,}  {100*v/tot:5.1f}%")
    print()
    print("entity_id form distribution:")
    for k, v in report["entity_forms"].items():
        print(f"  {k:<30} {v:>14,}  {100*v/tot:5.1f}%")
    print()
    print("origin distribution:")
    for k, v in list(report["origins"].items())[:10]:
        print(f"  {k:<30} {v:>14,}  {100*v/tot:5.1f}%")
    print()
    print("ctx_user_id distribution:")
    for k, v in list(report["ctx_user_id"].items())[:10]:
        print(f"  {k:<30} {v:>14,}  {100*v/tot:5.1f}%")
    print()
    print("ctx_id duplication (within-file, per occurrence):")
    print(f"  Total duplicate ctx_ids:          {report['ctx_id_dups_total']:,}")
    print(f"    same entity set:                {report['ctx_id_dups_same_entity']:,}")
    print(f"    multi entity sets:              {report['ctx_id_dups_multi_entity']:,}")
    print(f"    no entity (unclassifiable):     {report['ctx_id_dups_no_entity']:,}")
    print()
    print("ctx_parent_id resolution (occurrence-weighted, non-exclusive):")
    p = report["ctx_parent"]
    if p["parent_nonnull_occurrences"] == 0:
        print("  (no non-null parent_id found)")
    else:
        print(f"  Non-null parent_id occurrences:  {p['parent_nonnull_occurrences']:,}")
        print(f"  Resolved anywhere:               {p['resolved_any']:,}  ({p['resolved_any_pct']:.1f}%)")
        print(f"  Within same file:                {p['resolved_same_file']:,}")
        print(f"  Same folder, different file:     {p['resolved_same_folder_diff_file']:,}")
        print(f"  Cross folder:                    {p['resolved_cross_folder']:,}")
        print(f"  Unresolved:                      {p['unresolved']:,}  ({p['unresolved_pct']:.1f}%)")
    print()
    print("ctx_id presence across files:")
    print(f"  Distinct ctx_ids (corpus-wide):  {report['ctx_ids_corpus_distinct']:,}")
    print(f"  ctx_ids appearing in >1 file:    {report['ctx_ids_multi_file']:,}")
    print()
    print("VERDICTS")
    print("--------")
    for key in ("origin", "ctx_id", "ctx_parent_id", "ctx_user_id"):
        print(f"  {key:<15} {verdict.get(key, 'n/a')}")
    print()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("root", help="corpus root (directory of folders)")
    ap.add_argument("--sqlite", default="verify_events.sqlite")
    ap.add_argument("--report", default="verify_events_report.json")
    ap.add_argument("--limit", type=int, default=0, help="process only first N files (smoke test)")
    args = ap.parse_args()

    root = Path(args.root).resolve()
    if not root.is_dir():
        print(f"not a directory: {root}", file=sys.stderr)
        sys.exit(1)

    conn = open_db(Path(args.sqlite))

    global_event_types = Counter()
    global_origins = Counter()
    global_user_ids = Counter()
    global_entities = Counter()
    global_entity_forms = Counter()
    per_file = []
    files_processed = 0
    total_events = parse_errors = 0
    events_with_ctx = events_with_parent = events_with_user = 0
    ctx_id_dups_total = ctx_id_dups_same = ctx_id_dups_multi = ctx_id_dups_no_entity = 0
    parent_nonnull_occ = 0
    parent_within_file_occ = 0

    files = list(iter_jsonl_files(root))
    if args.limit:
        files = files[:args.limit]

    for fpath in files:
        folder = fpath.parent.name
        try:
            r = process_file(fpath, folder, conn)
        except Exception as e:
            print(f"[!] {fpath}: {e}", file=sys.stderr)
            continue

        per_file.append({k: v for k, v in r.items()
                         if k not in ("event_types", "origins", "user_ids",
                                      "entities", "entity_forms")})
        files_processed += 1
        total_events += r["events"]
        parse_errors += r["parse_errors"]
        events_with_ctx += r["events_with_ctx_id"]
        events_with_parent += r["events_with_parent_id"]
        events_with_user += r["events_with_user_id"]
        global_event_types.update(r["event_types"])
        global_origins.update(r["origins"])
        global_user_ids.update(r["user_ids"])
        global_entities.update(r["entities"])
        global_entity_forms.update(r["entity_forms"])
        ctx_id_dups_total += r["ctx_id_dups_total"]
        ctx_id_dups_same += r["ctx_id_dups_same_entity"]
        ctx_id_dups_multi += r["ctx_id_dups_multi_entity"]
        ctx_id_dups_no_entity += r["ctx_id_dups_no_entity"]
        parent_nonnull_occ += r["parent_nonnull_occ"]
        parent_within_file_occ += r["parent_within_file_resolved_occ"]

        if files_processed % 5 == 0:
            print(f"[..] {files_processed}/{len(files)} files, "
                  f"{total_events:,} events", file=sys.stderr)

    sql = run_sql_checks(conn)
    conn.close()

    report = {
        "root": str(root),
        "files_processed": files_processed,
        "total_events": total_events,
        "parse_errors": parse_errors,
        "events_with_ctx_id": events_with_ctx,
        "events_with_parent_id": events_with_parent,
        "events_with_user_id": events_with_user,
        "event_types": dict(global_event_types.most_common()),
        "entity_forms": dict(global_entity_forms.most_common()),
        "origins": dict(global_origins.most_common()),
        "ctx_user_id": dict(global_user_ids.most_common()),
        "entities": {
            "distinct": len(global_entities),
            "top_20": global_entities.most_common(20),
        },
        "ctx_id_dups_total": ctx_id_dups_total,
        "ctx_id_dups_same_entity": ctx_id_dups_same,
        "ctx_id_dups_multi_entity": ctx_id_dups_multi,
        "ctx_id_dups_no_entity": ctx_id_dups_no_entity,
        "ctx_parent": sql,
        "ctx_ids_corpus_distinct": sql["ctx_ids_corpus_distinct"],
        "ctx_ids_multi_file": sql["ctx_ids_multi_file"],
        "per_file": per_file,
    }

    v = verdicts(report)
    with open(args.report, "w") as fh:
        json.dump({**report, "verdicts": v}, fh, indent=2)

    print_summary(report, v)
    print(f"Report written: {args.report}")
    print(f"SQLite kept:    {args.sqlite}")


if __name__ == "__main__":
    main()