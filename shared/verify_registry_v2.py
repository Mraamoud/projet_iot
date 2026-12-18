#!/usr/bin/env python3
"""
verify_registry.py — Verify the JSON registry snapshots and how they relate
to the events stream.

v2 changes:
  - V2: diff by entity_id AND by unique_id (renames detection)
  - V2b: unique_id uniqueness across corpus
  - V4: five "silence" hypotheses + detailed inspection of the disabled-but-emitting anomalies

Usage:
    python3 verify_registry.py /path/to/corpus_root [--limit N]

Output:
    registry_verification_v2.txt / .json
"""

import argparse
import csv
import json
import sys
from collections import Counter, defaultdict
from pathlib import Path


def iter_day_folders(root):
    for folder in sorted(root.iterdir()):
        if not folder.is_dir():
            continue
        events_files = list(folder.glob("events-*.jsonl")) + list(folder.glob("events-*.jsonl.txt"))
        json_files = list(folder.glob("devices-*.json"))
        csv_files = list(folder.glob("*.csv"))
        yield {
            "day": folder.name,
            "events": events_files[0] if events_files else None,
            "devices_json": json_files[0] if json_files else None,
            "csvs": csv_files,
        }


def extract_from_json_snapshot(snapshot):
    area_name_to_id = {}
    for a in snapshot.get("areas", []):
        area_name_to_id[a.get("name")] = a.get("area_id")

    entities_by_eid = {}
    entities_by_uid = {}
    devices = {}
    dup_uids = []
    no_uid_count = 0

    for dev in snapshot.get("devices", []):
        did = dev.get("device_id")
        dev_area_name = dev.get("area")
        dev_area_id = area_name_to_id.get(dev_area_name) if dev_area_name else None
        if did:
            devices[did] = {
                "device_id": did,
                "name": dev.get("name"),
                "protocol": dev.get("protocol"),
                "manufacturer": dev.get("manufacturer"),
                "model": dev.get("model"),
                "model_id": dev.get("model_id"),
                "area_name": dev_area_name,
                "area_id": dev_area_id,
                "via_device_id": dev.get("via_device_id"),
                "disabled": dev.get("disabled"),
                "integrations": tuple(dev.get("integrations") or []),
            }
        for ent in dev.get("entities", []):
            eid = ent.get("entity_id")
            if not eid:
                continue
            uid = ent.get("unique_id")
            own_area_name = ent.get("area")
            own_area_id = area_name_to_id.get(own_area_name) if own_area_name else None
            rec = {
                "entity_id": eid,
                "unique_id": uid,
                "device_id": did,
                "domain": ent.get("domain"),
                "platform": ent.get("platform"),
                "device_class": ent.get("device_class"),
                "unit": ent.get("unit"),
                "state_class": ent.get("state_class"),
                "entity_category": ent.get("entity_category"),
                "own_area_name": own_area_name,
                "own_area_id": own_area_id,
                "resolved_area_id": own_area_id or dev_area_id,
                "resolved_area_name": own_area_name or dev_area_name,
                "disabled": ent.get("disabled"),
                "hidden": ent.get("hidden"),
                "name": ent.get("name"),
                "state": ent.get("state"),
            }
            entities_by_eid[eid] = rec
            if uid:
                if uid in entities_by_uid and entities_by_uid[uid]["entity_id"] != eid:
                    dup_uids.append((uid, entities_by_uid[uid]["entity_id"], eid))
                entities_by_uid[uid] = rec
            else:
                no_uid_count += 1

    areas = {a.get("area_id"): a.get("name") for a in snapshot.get("areas", [])}
    return entities_by_eid, entities_by_uid, devices, areas, dup_uids, no_uid_count


def parse_events_file(path):
    registry_updates = []
    entity_ids = set()
    entity_event_types = Counter()

    with path.open("r", encoding="utf-8-sig", errors="replace") as fh:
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

            data = obj.get("data") or {}
            et = obj.get("event_type")

            eid = data.get("entity_id")
            eids_here = []
            if isinstance(eid, str) and eid:
                eids_here.append(eid)
            elif isinstance(eid, list):
                for e in eid:
                    if isinstance(e, str) and e:
                        eids_here.append(e)
            sd = data.get("service_data")
            if isinstance(sd, dict):
                eid2 = sd.get("entity_id")
                if isinstance(eid2, str) and eid2:
                    eids_here.append(eid2)
                elif isinstance(eid2, list):
                    for e in eid2:
                        if isinstance(e, str) and e:
                            eids_here.append(e)

            for e in eids_here:
                entity_ids.add(e)
                if et:
                    entity_event_types[(e, et)] += 1

            if et == "entity_registry_updated":
                registry_updates.append({
                    "entity_id": data.get("entity_id"),
                    "action": data.get("action"),
                    "changes": data.get("changes"),
                    "ts": obj.get("time_fired"),
                })

    return registry_updates, entity_ids, entity_event_types


def inspect_csv(path):
    try:
        with path.open("r", encoding="utf-8-sig", errors="replace", newline="") as fh:
            reader = csv.reader(fh)
            header = next(reader, None)
            rows = []
            for i, row in enumerate(reader):
                if i >= 2:
                    break
                rows.append(row)
            return {"header": header, "sample_rows": rows}
    except Exception as e:
        return {"error": str(e)}


def diff_by_key(prev, curr, exclude=("state",)):
    prev_ids = set(prev.keys())
    curr_ids = set(curr.keys())
    added = curr_ids - prev_ids
    removed = prev_ids - curr_ids
    common = prev_ids & curr_ids

    changed = {}
    for k in common:
        p = prev[k]
        c = curr[k]
        diff = {}
        for field in set(p.keys()) | set(c.keys()):
            if field in exclude:
                continue
            pv = p.get(field)
            cv = c.get(field)
            if pv != cv:
                diff[field] = (pv, cv)
        if diff:
            changed[k] = diff
    return added, removed, changed


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("root")
    ap.add_argument("--out-txt", default="registry_verification_v2.txt")
    ap.add_argument("--out-json", default="registry_verification_v2.json")
    ap.add_argument("--limit", type=int, default=0)
    args = ap.parse_args()

    root = Path(args.root).resolve()
    if not root.is_dir():
        print(f"not a directory: {root}", file=sys.stderr)
        sys.exit(1)

    days_info = list(iter_day_folders(root))
    if args.limit:
        days_info = days_info[:args.limit]
    print(f"Days to process: {len(days_info)}", file=sys.stderr)

    day_data = {}
    for idx, d in enumerate(days_info):
        day = d["day"]
        rec = {
            "day": day,
            "entities_eid": {},
            "entities_uid": {},
            "devices": {},
            "areas": {},
            "counts": None,
            "generated_at": None,
            "registry_updates": [],
            "event_entity_ids": set(),
            "entity_event_types": Counter(),
            "dup_uids": [],
            "no_uid_count": 0,
            "csv_samples": [],
        }

        if d["devices_json"] and d["devices_json"].is_file():
            try:
                with d["devices_json"].open("r", encoding="utf-8") as f:
                    snap = json.load(f)
                eid_map, uid_map, dev, a, dup_uids, no_uid = extract_from_json_snapshot(snap)
                rec["entities_eid"] = eid_map
                rec["entities_uid"] = uid_map
                rec["devices"] = dev
                rec["areas"] = a
                rec["counts"] = snap.get("counts")
                rec["generated_at"] = snap.get("generated_at")
                rec["dup_uids"] = dup_uids
                rec["no_uid_count"] = no_uid
            except Exception as ex:
                print(f"[!] {d['devices_json']}: {ex}", file=sys.stderr)

        if d["events"] and d["events"].is_file():
            try:
                ru, eids, etypes = parse_events_file(d["events"])
                rec["registry_updates"] = ru
                rec["event_entity_ids"] = eids
                rec["entity_event_types"] = etypes
            except Exception as ex:
                print(f"[!] {d['events']}: {ex}", file=sys.stderr)

        for c in d["csvs"][:1]:
            rec["csv_samples"].append({"name": c.name, **inspect_csv(c)})

        day_data[day] = rec
        print(f"  [{idx+1}/{len(days_info)}] {day}: eid={len(rec['entities_eid'])} "
              f"uid={len(rec['entities_uid'])} ru={len(rec['registry_updates'])}",
              file=sys.stderr)

    days_sorted = sorted(day_data)

    json_eid_union = set()
    json_uid_union = set()
    event_union = set()
    for day in days_sorted:
        json_eid_union |= set(day_data[day]["entities_eid"].keys())
        json_uid_union |= set(day_data[day]["entities_uid"].keys())
        event_union |= day_data[day]["event_entity_ids"]

    # Rename / reuse detection across corpus
    uid_to_eids = defaultdict(set)
    eid_to_uids = defaultdict(set)
    for day in days_sorted:
        for uid, rec in day_data[day]["entities_uid"].items():
            uid_to_eids[uid].add(rec["entity_id"])
        for eid, rec in day_data[day]["entities_eid"].items():
            if rec.get("unique_id"):
                eid_to_uids[eid].add(rec["unique_id"])

    renamed_uids = {u: e for u, e in uid_to_eids.items() if len(e) > 1}
    reused_eids = {e: u for e, u in eid_to_uids.items() if len(u) > 1}

    only_json_eid = json_eid_union - event_union
    only_events = event_union - json_eid_union
    in_both = json_eid_union & event_union

    L = []
    def w(s=""):
        L.append(s)

    w("=" * 78)
    w("REGISTRY VERIFICATION v2")
    w("=" * 78)
    w(f"Corpus: {root}")
    w(f"Days:   {len(days_sorted)}")
    w()
    w("SUMMARY")
    w("-------")
    w(f"  JSON entity_id union:       {len(json_eid_union)}")
    w(f"  JSON unique_id union:       {len(json_uid_union)}")
    w(f"  eid_union - uid_union:      {len(json_eid_union) - len(json_uid_union)}  "
      f"(should equal rename count roughly)")
    w(f"  unique_id → multiple eids:  {len(renamed_uids)}")
    w(f"  entity_id → multiple uids:  {len(reused_eids)}")
    w(f"  Events entity union:        {len(event_union)}")
    w(f"  In both:                    {len(in_both)}")
    w(f"  Only in JSON (silent):      {len(only_json_eid)}")
    w(f"  Only in events:             {len(only_events)}")
    w()

    # ---- V1 ----
    w("=" * 78)
    w("V1 — JSON SNAPSHOT INVENTORY")
    w("=" * 78)
    for day in days_sorted:
        rec = day_data[day]
        counts = rec["counts"] or {}
        w(f"  {day}: eid={len(rec['entities_eid']):5d} uid={len(rec['entities_uid']):5d} "
          f"no_uid={rec['no_uid_count']} dup_uid={len(rec['dup_uids'])} "
          f"dev={len(rec['devices']):3d}  claimed_ent={counts.get('entities')} "
          f"gen={rec['generated_at']}")
    w()

    # ---- V2 by entity_id AND unique_id ----
    w("=" * 78)
    w("V2 — DAY-TO-DAY CHANGES: by entity_id vs by unique_id")
    w("=" * 78)
    w("  Interpretation:")
    w("    eid-added but NOT uid-added   → rename targets (same entity, new eid)")
    w("    uid-changed (entity_id field) → rename")
    w("    both added + both removed     → truly new/removed entity")
    w()

    total_renames_list = []
    for i in range(1, len(days_sorted)):
        prev_day = days_sorted[i - 1]
        curr_day = days_sorted[i]
        prev_eid = day_data[prev_day]["entities_eid"]
        curr_eid = day_data[curr_day]["entities_eid"]
        prev_uid = day_data[prev_day]["entities_uid"]
        curr_uid = day_data[curr_day]["entities_uid"]

        a_e, r_e, c_e = diff_by_key(prev_eid, curr_eid, exclude=("state",))
        a_u, r_u, c_u = diff_by_key(prev_uid, curr_uid, exclude=("state", "entity_id"))

        # Renames: uid in both, eid changed
        renames = {}
        for uid in set(prev_uid) & set(curr_uid):
            peid = prev_uid[uid]["entity_id"]
            ceid = curr_uid[uid]["entity_id"]
            if peid != ceid:
                renames[uid] = (peid, ceid)
                total_renames_list.append((prev_day, curr_day, uid, peid, ceid))

        if not (a_e or r_e or c_e or a_u or r_u or c_u or renames):
            continue

        w(f"\n  {prev_day} -> {curr_day}:")
        w(f"    by entity_id:  added={len(a_e):3d} removed={len(r_e):3d} changed={len(c_e):3d}")
        w(f"    by unique_id:  added={len(a_u):3d} removed={len(r_u):3d} changed={len(c_u):3d}")
        w(f"    renames:       {len(renames)}")
        if renames:
            for uid, (pe, ce) in list(renames.items())[:5]:
                w(f"      {uid}: {pe} -> {ce}")
        if len(a_e) != len(a_u):
            diff_count = len(a_e) - len(a_u)
            w(f"    NOTE: eid-added={len(a_e)} vs uid-added={len(a_u)} "
              f"(diff {diff_count} — likely rename targets)")

    w()
    if total_renames_list:
        w(f"  TOTAL RENAMES ACROSS CORPUS: {len(total_renames_list)}")
    else:
        w("  TOTAL RENAMES ACROSS CORPUS: 0")
    w()

    # ---- V2b unique_id uniqueness ----
    w("=" * 78)
    w("V2b — UNIQUE_ID UNIQUENESS ACROSS CORPUS")
    w("=" * 78)
    w(f"  unique_ids mapping to >1 entity_id (renames): {len(renamed_uids)}")
    for uid, eids in list(renamed_uids.items())[:20]:
        w(f"    {uid}: {sorted(eids)}")
    w(f"  entity_ids mapping to >1 unique_id (device swaps): {len(reused_eids)}")
    for eid, uids in list(reused_eids.items())[:20]:
        w(f"    {eid}: {sorted(uids)}")
    w()

    # ---- V3 ----
    w("=" * 78)
    w("V3 — COVERAGE (by entity_id, since events reference entity_id)")
    w("=" * 78)
    w(f"  JSON union (eid):  {len(json_eid_union)}")
    w(f"  JSON union (uid):  {len(json_uid_union)}")
    w(f"  Events union:      {len(event_union)}")
    w(f"  In both:           {len(in_both)}")
    w(f"  Only in JSON:      {len(only_json_eid)}")
    w(f"  Only in events:    {len(only_events)}")
    w()

    # ---- V4 multiple hypotheses ----
    w("=" * 78)
    w("V4 — SILENT ENTITIES — MULTIPLE HYPOTHESES")
    w("=" * 78)

    # Use most recent view per entity
    all_seen = {}
    for day in days_sorted:
        for eid, rec in day_data[day]["entities_eid"].items():
            all_seen[eid] = rec

    silent_set = only_json_eid
    silent_props = {eid: all_seen.get(eid) for eid in silent_set if all_seen.get(eid)}
    nonsilent_props = {eid: all_seen[eid] for eid in all_seen if eid not in silent_set}
    n = len(silent_props)

    # A: disabled
    A_silent_disabled = sum(1 for p in silent_props.values() if p.get("disabled")) # type: ignore
    A_disabled_total = sum(1 for p in all_seen.values() if p.get("disabled"))
    A_disabled_nonsilent = A_disabled_total - A_silent_disabled
    w(f"  Silent n = {n}")
    w()
    w(f"  Hypothesis A — disabled")
    w(f"    silent & disabled:       {A_silent_disabled}/{n}  ({100*A_silent_disabled/max(n,1):.1f}%)")
    w(f"    disabled total:          {A_disabled_total}")
    w(f"    disabled → silent:       {A_silent_disabled}/{A_disabled_total}  "
      f"({100*A_silent_disabled/max(A_disabled_total,1):.1f}%)")
    w(f"    disabled BUT emitting:   {A_disabled_nonsilent}  ← anomaly")
    w()

    # B: hidden
    B_silent_hidden = sum(1 for p in silent_props.values() if p.get("hidden")) # type: ignore
    B_all_hidden = sum(1 for p in all_seen.values() if p.get("hidden"))
    w(f"  Hypothesis B — hidden")
    w(f"    silent & hidden:  {B_silent_hidden}/{n}  ({100*B_silent_hidden/max(n,1):.1f}%)")
    w(f"    all hidden:       {B_all_hidden}")
    w()

    # C: entity_category
    C_silent = Counter(p.get("entity_category") for p in silent_props.values()) # type: ignore
    C_nonsilent = Counter(p.get("entity_category") for p in nonsilent_props.values())
    w(f"  Hypothesis C — entity_category")
    w(f"    silent:     {dict(C_silent)}")
    w(f"    non-silent: {dict(C_nonsilent)}")
    w()

    # D: state value
    def state_bucket(p):
        st = p.get("state")
        if st is None: return "<null>"
        if st == "unavailable": return "unavailable"
        if st == "unknown": return "unknown"
        return "<value>"

    D_silent = Counter(state_bucket(p) for p in silent_props.values())
    D_nonsilent = Counter(state_bucket(p) for p in nonsilent_props.values())
    w(f"  Hypothesis D — state field in JSON")
    w(f"    silent:     {dict(D_silent)}")
    w(f"    non-silent: {dict(D_nonsilent)}")
    w()

    # E: registry_updated presence
    ru_entity_ids = set()
    for day in days_sorted:
        for ru in day_data[day]["registry_updates"]:
            if ru["entity_id"]:
                ru_entity_ids.add(ru["entity_id"])
    E_silent = len(silent_set & ru_entity_ids)
    E_nonsilent = len(set(nonsilent_props) & ru_entity_ids)
    w(f"  Hypothesis E — entity_registry_updated presence")
    w(f"    silent with RU:      {E_silent}/{n}")
    w(f"    non-silent with RU:  {E_nonsilent}/{len(nonsilent_props)}")
    w()

    # Anomaly: disabled but emitting
    w(f"  ANOMALY DETAIL — disabled entities that DO emit events "
      f"({A_disabled_nonsilent} entities)")
    disabled_nonsilent = [eid for eid, p in all_seen.items()
                          if p.get("disabled") and eid in event_union]
    for eid in sorted(disabled_nonsilent)[:30]:
        p = all_seen.get(eid, {})
        # days it emits
        emit_days = []
        etypes_for_eid = Counter()
        for day in days_sorted:
            if eid in day_data[day]["event_entity_ids"]:
                emit_days.append(day)
            for (e, et), cnt in day_data[day]["entity_event_types"].items():
                if e == eid:
                    etypes_for_eid[et] += cnt
        # was it enabled on any day?
        enabled_days = []
        for day in days_sorted:
            rec = day_data[day]["entities_eid"].get(eid)
            if rec and not rec.get("disabled"):
                enabled_days.append(day)

        w(f"    {eid}")
        w(f"      cat={p.get('entity_category')} platform={p.get('platform')} "
          f"domain={p.get('domain')}")
        w(f"      emits on {len(emit_days)} day(s): {emit_days[:3]}"
          f"{'...' if len(emit_days) > 3 else ''}")
        w(f"      event types: {dict(etypes_for_eid.most_common(5))}")
        w(f"      was enabled on any day: {'YES: ' + str(enabled_days[:3]) if enabled_days else 'NO (always disabled)'}")
        w()

    # ---- V5 filtered ----
    w("=" * 78)
    w("V5 — ENTITIES IN EVENTS BUT NOT IN JSON (n={})".format(len(only_events)))
    w("=" * 78)
    dom_counts = Counter(eid.split(".")[0] for eid in only_events if "." in eid)
    w(f"  domain distribution:")
    for dom, c in dom_counts.most_common(20):
        w(f"    {str(dom):15s} {c}")
    w()

    # ---- V6 condensed ----
    w("=" * 78)
    w("V6 — entity_registry_updated SCHEMA (condensed)")
    w("=" * 78)
    all_ru = []
    for day in days_sorted:
        all_ru.extend(day_data[day]["registry_updates"])
    w(f"  Total: {len(all_ru)}")
    w(f"  actions: {dict(Counter(ru['action'] for ru in all_ru))}")
    change_keys = Counter()
    for ru in all_ru:
        ch = ru.get("changes")
        if isinstance(ch, dict):
            for k in ch:
                change_keys[k] += 1
    w(f"  change keys (top 15):")
    for k, c in change_keys.most_common(15):
        w(f"    {str(k):30s} {c}")
    w()

    # ---- V7 by unique_id ----
    w("=" * 78)
    w("V7 — CROSS-CHECK: JSON DIFFS (by unique_id) vs REGISTRY_UPDATED")
    w("=" * 78)
    total_a_u = total_r_u = total_c_u = 0
    total_a_match = total_r_match = total_c_match = 0

    for i in range(1, len(days_sorted)):
        prev_day = days_sorted[i - 1]
        curr_day = days_sorted[i]
        prev_uid = day_data[prev_day]["entities_uid"]
        curr_uid = day_data[curr_day]["entities_uid"]

        a_u, r_u, c_u = diff_by_key(prev_uid, curr_uid, exclude=("state", "entity_id"))
        if not (a_u or r_u or c_u):
            continue

        added_eids = {curr_uid[u]["entity_id"] for u in a_u if u in curr_uid}
        removed_eids = {prev_uid[u]["entity_id"] for u in r_u if u in prev_uid}
        changed_eids = {curr_uid[u]["entity_id"] for u in c_u if u in curr_uid}

        ru_eids = {ru["entity_id"] for ru in day_data[curr_day]["registry_updates"]
                   if ru["entity_id"]}

        am = len(added_eids & ru_eids)
        rm = len(removed_eids & ru_eids)
        cm = len(changed_eids & ru_eids)

        total_a_u += len(a_u); total_a_match += am
        total_r_u += len(r_u); total_r_match += rm
        total_c_u += len(c_u); total_c_match += cm

        w(f"  {prev_day} -> {curr_day}: "
          f"uid-added={len(a_u)}(matched {am})  "
          f"uid-removed={len(r_u)}(matched {rm})  "
          f"uid-changed={len(c_u)}(matched {cm})")

    w()
    w(f"  TOTALS: added={total_a_u} (matched {total_a_match}, "
      f"{100*total_a_match/max(total_a_u,1):.0f}%)")
    w(f"          removed={total_r_u} (matched {total_r_match})")
    w(f"          changed={total_c_u} (matched {total_c_match}, "
      f"{100*total_c_match/max(total_c_u,1):.0f}%)")
    w()

    # ---- V8 CSV ----
    w("=" * 78)
    w("V8 — CSV (first day)")
    w("=" * 78)
    for day in days_sorted[:1]:
        for csv_info in day_data[day]["csv_samples"]:
            w(f"  {day}: {csv_info['name']}")
            w(f"    header: {csv_info['header']}")
            w(f"    (CSV columns mirror JSON fields — redundant, ignorable)")
    w()

    txt = "\n".join(L)
    with open(args.out_txt, "w", encoding="utf-8") as f:
        f.write(txt)

    summary = {
        "days": len(days_sorted),
        "json_eid_union": len(json_eid_union),
        "json_uid_union": len(json_uid_union),
        "event_union": len(event_union),
        "in_both": len(in_both),
        "only_json": len(only_json_eid),
        "only_events": len(only_events),
        "renamed_uids": len(renamed_uids),
        "reused_eids": len(reused_eids),
        "silent_disabled": A_silent_disabled,
        "disabled_nonsilent": A_disabled_nonsilent,
    }
    with open(args.out_json, "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2)

    print(f"\nReport: {args.out_txt}", file=sys.stderr)
    print(f"JSON:   {args.out_json}", file=sys.stderr)


if __name__ == "__main__":
    main()