"""
load_events.py — load the corpus into TimescaleDB.

Reads:
  - drain3_state.bin (template cluster state from inventory.py)
  - code/data/**/*.jsonl

Writes:
  - templates  (all Drain3 clusters, ~1452 rows)
  - events     (all events, hypertable)

Idempotent: re-running is safe. Templates are re-synced, events use
ON CONFLICT (event_uid, ts) DO NOTHING.
"""

import os
import argparse
import hashlib
import json
import sys
from pathlib import Path
from dotenv import load_dotenv
load_dotenv()


import psycopg

from drain3 import TemplateMiner # type: ignore
from drain3.file_persistence import FilePersistence # type: ignore
from drain3.template_miner_config import TemplateMinerConfig # type: ignore


# ---------- event_uid ----------

def compute_uid(obj):
    """sha256 of canonical JSON. Stable across key ordering."""
    canon = json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canon.encode("utf-8")).hexdigest()


# ---------- Drain3 line builder (must match inventory.py exactly) ----------

IDENTITY_KEYS = {
    "friendly_name", "unique_id", "device_id", "config_entry_id",
    "flow_id", "issue_id", "id", "parent_id", "user_id",
    "last_changed", "last_reported", "last_updated",
}


def _scalar(v, key):
    if v is None:
        return "null"
    if isinstance(v, bool):
        return "true" if v else "false"
    s = str(v)
    if key in IDENTITY_KEYS:
        return "<*>"
    if key == "entity_id" and "." in s:
        return f"{s.split('.', 1)[0]}.*"
    if len(s) > 40:
        s = s[:40] + "…"
    return s.replace("\n", " ").replace("\t", " ").replace(" ", "_")


def _flatten(obj, prefix, out, leaf_key=None):
    if isinstance(obj, dict):
        for k in sorted(obj.keys()):
            if k == "context":
                continue
            v = obj[k]
            key = f"{prefix}.{k}" if prefix else k
            if isinstance(v, (dict, list)):
                _flatten(v, key, out, leaf_key=k)
            else:
                out.append(f"{key}={_scalar(v, k)}")
    elif isinstance(obj, list):
        if obj:
            for i, item in enumerate(obj[:3]):
                if isinstance(item, (dict, list)):
                    _flatten(item, f"{prefix}[{i}]", out, leaf_key=leaf_key)
                else:
                    out.append(f"{prefix}[{i}]={_scalar(item, leaf_key)}")
            if len(obj) > 3:
                out.append(f"{prefix}.len={len(obj)}")
        else:
            out.append(f"{prefix}=[]")

def _dsn_from_env():
    user = os.getenv("DB_USER", "iot_agent")
    pw   = os.getenv("DB_PASSWORD", "")
    host = os.getenv("DB_HOST", "127.0.0.1")
    port = os.getenv("DB_PORT", "5432")
    db   = os.getenv("DB_NAME", "iot_memory")
    return f"postgresql://{user}:{pw}@{host}:{port}/{db}"

def extract_domain(obj):
    data = obj.get("data")
    if not isinstance(data, dict):
        return ""
    if isinstance(data.get("domain"), str):
        return data["domain"]
    eid = data.get("entity_id")
    if isinstance(eid, str) and "." in eid:
        return eid.split(".", 1)[0]
    sd = data.get("service_data")
    if isinstance(sd, dict):
        eids = sd.get("entity_id")
        if isinstance(eids, str) and "." in eids:
            return eids.split(".", 1)[0]
        if isinstance(eids, list) and eids:
            first = eids[0]
            if isinstance(first, str) and "." in first:
                return first.split(".", 1)[0]
    return ""


def build_drain_line(obj):
    et = obj.get("event_type") or "unknown"
    domain = extract_domain(obj)
    prefix = f"{et}:{domain}" if domain else et
    parts = [prefix]
    data = obj.get("data")
    if isinstance(data, dict):
        _flatten(data, "", parts)
    return " ".join(parts)


# ---------- field extraction ----------

def extract_entity_id(obj):
    """Scalar entity_id only. List form (call_service) stays NULL, in payload."""
    data = obj.get("data") or {}
    v = data.get("entity_id")
    if isinstance(v, str) and v:
        return v
    return None


def extract_ctx_fields(obj):
    ctx = obj.get("context") or {}
    return ctx.get("id"), ctx.get("parent_id")


def template_event_type(tpl):
    first = tpl.split(" ", 1)[0]
    if ":" in first:
        return first.split(":", 1)[0]
    return first


# ---------- file iterator ----------

def iter_jsonl_files(root):
    for p in sorted(root.rglob("*")):
        if p.is_file() and (p.name.endswith(".jsonl") or p.name.endswith(".jsonl.txt")):
            yield p


# ---------- DB ops ----------

def ensure_staging(conn):
    with conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS events_stage (
                ts            timestamptz NOT NULL,
                event_uid     text        NOT NULL,
                entity_id     text,
                event_type    text        NOT NULL,
                ctx_id        text,
                ctx_parent_id text,
                template_id   text,
                payload       jsonb       NOT NULL
            )
        """)
    conn.commit()


def load_templates(conn, miner):
    rows = []
    for cluster in miner.drain.clusters:
        tpl = cluster.get_template()
        rows.append((str(cluster.cluster_id), template_event_type(tpl), tpl))
    with conn.cursor() as cur:
        cur.execute("TRUNCATE templates")
        cur.executemany(
            "INSERT INTO templates (template_id, event_type, text) "
            "VALUES (%s, %s, %s) ON CONFLICT (template_id) DO NOTHING",
            rows,
        )
    conn.commit()
    return len(rows)


def flush_batch(conn, batch):
    """batch: list of 8-tuples. Returns rows actually inserted."""
    if not batch:
        return 0
    try:
        with conn.cursor() as cur:
            cur.execute("TRUNCATE events_stage")
            with cur.copy(
                "COPY events_stage (ts, event_uid, entity_id, event_type, "
                "ctx_id, ctx_parent_id, template_id, payload) "
                "FROM STDIN"
            ) as copy:
                for row in batch:
                    copy.write_row(row)
            cur.execute(
                "INSERT INTO events SELECT * FROM events_stage "
                "ON CONFLICT (event_uid, ts) DO NOTHING"
            )
            inserted = cur.rowcount
            cur.execute("TRUNCATE events_stage")
        conn.commit()
        return inserted
    except Exception:
        conn.rollback()
        raise


def load_events(conn, files, miner, batch_size=10000):
    total = 0
    inserted = 0
    skipped_null_byte = 0
    skipped_no_ts = 0
    batch = []

    for i, fpath in enumerate(files, 1):
        try:
            with fpath.open("r", encoding="utf-8-sig", errors="replace") as fh:
                for line in fh:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        obj = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    if not isinstance(obj, dict):
                        continue

                    ts = obj.get("time_fired")
                    if not ts:
                        skipped_no_ts += 1
                        continue

                    payload_json = json.dumps(obj, ensure_ascii=False)
                    if "\x00" in payload_json:
                        skipped_null_byte += 1
                        continue

                    event_uid = compute_uid(obj)
                    event_type = obj.get("event_type") or "<unknown>"
                    entity_id = extract_entity_id(obj)
                    ctx_id, ctx_parent_id = extract_ctx_fields(obj)

                    dl = build_drain_line(obj)
                    match = miner.match(dl)
                    template_id = str(match.cluster_id) if match else None

                    batch.append((
                        ts, event_uid, entity_id, event_type,
                        ctx_id, ctx_parent_id, template_id, payload_json,
                    ))

                    if len(batch) >= batch_size:
                        inserted += flush_batch(conn, batch)
                        total += len(batch)
                        batch.clear()
                        if total % 100000 == 0:
                            print(f"  [{i}/{len(files)}] {total:,} processed  "
                                  f"({inserted:,} inserted)", file=sys.stderr)
        except Exception as e:
            print(f"[!] {fpath}: {e}", file=sys.stderr)
            continue

        print(f"  file {i}/{len(files)}: {fpath.name}", file=sys.stderr)

    if batch:
        inserted += flush_batch(conn, batch)
        total += len(batch)

    return total, inserted, skipped_null_byte, skipped_no_ts


# ---------- main ----------

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("corpus_root")
    ap.add_argument("--dsn", default=_dsn_from_env())
    ap.add_argument("--drain-state", 
                    default=str(Path(__file__).resolve().parent / "drain3_state.bin"))
    ap.add_argument("--limit", type=int, default=0, help="smoke test: first N files")
    ap.add_argument("--batch-size", type=int, default=10000)
    args = ap.parse_args()

    root = Path(args.corpus_root).resolve()
    if not root.is_dir():
        print(f"not a directory: {root}", file=sys.stderr)
        sys.exit(1)

    state_path = Path(args.drain_state)
    if not state_path.is_file():
        print(f"drain3 state not found: {state_path}", file=sys.stderr)
        sys.exit(1)

    # Load Drain3 state
    config = TemplateMinerConfig()
    config.drain_sim_threshold = 0.4
    config.drain_depth = 20
    miner = TemplateMiner(
        persistence_handler=FilePersistence(str(state_path)),
        config=config,
    )
    print(f"Drain3 state: {len(miner.drain.clusters)} templates", file=sys.stderr)

    files = list(iter_jsonl_files(root))
    if args.limit:
        files = files[:args.limit]
    print(f"Files: {len(files)}", file=sys.stderr)

    with psycopg.connect(args.dsn) as conn:
        ensure_staging(conn)
        n_tpl = load_templates(conn, miner)
        print(f"Templates synced: {n_tpl:,}", file=sys.stderr)

        total, inserted, skipped_null_byte, skipped_no_ts = load_events(
            conn, files, miner, batch_size=args.batch_size
        )
        print(f"\nProcessed: {total:,}   Inserted: {inserted:,}", file=sys.stderr)
        if skipped_null_byte:
            print(f"Skipped (null byte in payload): {skipped_null_byte}", file=sys.stderr)
        if skipped_no_ts:
            print(f"Skipped (no time_fired): {skipped_no_ts}", file=sys.stderr)


if __name__ == "__main__":
    main()