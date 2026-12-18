#!/usr/bin/env python3
"""
verify_registry.py — Verify the JSON registry snapshots and how they relate
to the events stream.

Answers:
  V1  What's in each JSON snapshot (entities/devices/areas/counts)?
  V2  What changes between consecutive days? (added / removed / properties)
  V3  Coverage: JSON union vs events union vs intersection
  V4  Silent entities — in JSON but never emitted an event. Why?
  V5  Filtered entities — in events but not in JSON. What domain are they?
  V6  entity_registry_updated — what's in `changes`? Consistent schema?
  V7  Cross-check: do JSON diffs match registry_updated events?
  V8  What's in the CSV files?

Usage:
    python3 verify_registry.py /path/to/corpus_root
    python3 verify_registry.py /path/to/corpus_root --limit 3    # smoke test

Output:
    registry_verification.txt   — human-readable report
    registry_verification.json  — machine-readable summary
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
    """Return (entities, devices, areas) with resolved area_ids."""
    area_name_to_id = {}
    for a in snapshot.get("areas", []):
        area_name_to_id[a.get("name")] = a.get("area_id")

    entities = {}
    devices = {}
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
            own_area_name = ent.get("area")
            own_area_id = area_name_to_id.get(own_area_name) if own_area_name else None
            entities[eid] = {
                "entity_id": eid,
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
                "unique_id": ent.get("unique_id"),
                "name": ent.get("name"),
                "state": ent.get("state"),
            }

    areas = {a.get("area_id"): a.get("name") for a in snapshot.get("areas", [])}
    return entities, devices, areas


def parse_events_file(path):
    """Return (registry_updates, entity_ids_in_events)."""
    registry_updates = []
    entity_ids = set()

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
            if isinstance(eid, str) and eid:
                entity_ids.add(eid)
            elif isinstance(eid, list):
                for e in eid:
                    if isinstance(e, str) and e:
                        entity_ids.add(e)

            sd = data.get("service_data")
            if isinstance(sd, dict):
                eid2 = sd.get("entity_id")
                if isinstance(eid2, str) and eid2:
                    entity_ids.add(eid2)
                elif isinstance(eid2, list):
                    for e in eid2:
                        if isinstance(e, str) and e:
                            entity_ids.add(e)

            if et == "entity_registry_updated":
                registry_updates.append({
                    "entity_id": data.get("entity_id"),
                    "action": data.get("action"),
                    "changes": data.get("changes"),
                    "ts": obj.get("time_fired"),
                })

    return registry_updates, entity_ids


def inspect_csv(path):
    try:
        with path.open("r", encoding="utf-8-sig", errors="replace", newline="") as fh:
            reader = csv.reader(fh)
            header = next(reader, None)
            rows = []
            for i, row in enumerate(reader):
                if i >= 3:
                    break
                rows.append(row)
            return {"header": header, "sample_rows": rows}
    except Exception as e:
        return {"error": str(e)}


def diff_entities(prev, curr, exclude=("entity_id", "state")):
    """Return (added, removed, changed).

    changed[eid] = {field: (prev_val, curr_val)} — includes both value changes
    and schema changes (field added/removed).
    """
    prev_ids = set(prev.keys())
    curr_ids = set(curr.keys())
    added = curr_ids - prev_ids
    removed = prev_ids - curr_ids
    common = prev_ids & curr_ids

    changed = {}
    for eid in common:
        p = prev[eid]
        c = curr[eid]
        diff = {}
        for field in set(p.keys()) | set(c.keys()):
            if field in exclude:
                continue
            pv = p.get(field)
            cv = c.get(field)
            if pv != cv:
                diff[field] = (pv, cv)
        if diff:
            changed[eid] = diff
    return added, removed, changed


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("root")
    ap.add_argument("--out-txt", default="registry_verification.txt")
    ap.add_argument("--out-json", default="registry_verification.json")
    ap.add_argument("--limit", type=int, default=0,
                    help="smoke test: first N days only")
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
        rec = {"day": day, "entities": {}, "devices": {}, "areas": {},
               "counts": None, "generated_at": None,
               "registry_updates": [], "event_entity_ids": set(),
               "csv_samples": []}

        if d["devices_json"] and d["devices_json"].is_file():
            try:
                with d["devices_json"].open("r", encoding="utf-8") as f:
                    snap = json.load(f)
                e, dev, a = extract_from_json_snapshot(snap)
                rec["entities"] = e
                rec["devices"] = dev
                rec["areas"] = a
                rec["counts"] = snap.get("counts")
                rec["generated_at"] = snap.get("generated_at")
            except Exception as ex:
                print(f"[!] {d['devices_json']}: {ex}", file=sys.stderr)

        if d["events"] and d["events"].is_file():
            try:
                ru, eids = parse_events_file(d["events"])
                rec["registry_updates"] = ru
                rec["event_entity_ids"] = eids
            except Exception as ex:
                print(f"[!] {d['events']}: {ex}", file=sys.stderr)

        for c in d["csvs"][:1]:
            rec["csv_samples"].append({"name": c.name, **inspect_csv(c)})

        day_data[day] = rec
        print(f"  [{idx+1}/{len(days_info)}] {day}: "
              f"ent={len(rec['entities'])} dev={len(rec['devices'])} "
              f"areas={len(rec['areas'])} ru={len(rec['registry_updates'])}",
              file=sys.stderr)

    days_sorted = sorted(day_data)

    # ---- unions / intersections ----
    json_union = set()
    json_intersection = None
    event_union = set()
    for day in days_sorted:
        eids = set(day_data[day]["entities"].keys())
        json_union |= eids
        json_intersection = eids if json_intersection is None else (json_intersection & eids)
        event_union |= day_data[day]["event_entity_ids"]
    json_intersection = json_intersection or set()

    in_both = json_union & event_union
    only_json = json_union - event_union
    only_events = event_union - json_union

    # ---- report ----
    L = []
    def w(s=""):
        L.append(s)

    # ---- summary at top ----
    w("=" * 78)
    w("REGISTRY VERIFICATION REPORT")
    w("=" * 78)
    w(f"Corpus: {root}")
    w(f"Days:   {len(days_sorted)}")
    w()
    w("SUMMARY")
    w("-------")
    w(f"  Entities in JSON union:            {len(json_union)}")
    w(f"  Entities in JSON intersection:     {len(json_intersection)}")
    w(f"  Entities in events union:          {len(event_union)}")
    w(f"  In both:                           {len(in_both)}")
    w(f"  Only in JSON (silent):             {len(only_json)}")
    w(f"  Only in events (filtered?):        {len(only_events)}")
    w()

    # ---- V1 inventory ----
    w("=" * 78)
    w("V1 — JSON SNAPSHOT INVENTORY (per day)")
    w("=" * 78)
    for day in days_sorted:
        rec = day_data[day]
        counts = rec["counts"] or {}
        w(f"  {day}: ent={len(rec['entities']):5d} dev={len(rec['devices']):4d} "
          f"areas={len(rec['areas']):2d}  "
          f"claimed ent={counts.get('entities')} dev={counts.get('devices')} "
          f"filt_ent={counts.get('filtered_entities')} filt_dev={counts.get('filtered_devices')}  "
          f"generated_at={rec['generated_at']}")
    w()

    # ---- V2 day-to-day diffs ----
    w("=" * 78)
    w("V2 — ENTITY SET CHANGES DAY-TO-DAY (added / removed / property changed)")
    w("=" * 78)
    for i in range(1, len(days_sorted)):
        prev_day = days_sorted[i - 1]
        curr_day = days_sorted[i]
        prev_e = day_data[prev_day]["entities"]
        curr_e = day_data[curr_day]["entities"]
        added, removed, changed = diff_entities(prev_e, curr_e)

        if not (added or removed or changed):
            continue

        w(f"\n  {prev_day} -> {curr_day}:")
        w(f"    added={len(added)}  removed={len(removed)}  changed={len(changed)}")
        if added and len(added) <= 5:
            w(f"      added: {sorted(added)}")
        elif added:
            w(f"      added (first 5): {sorted(added)[:5]} ...")
        if removed and len(removed) <= 5:
            w(f"      removed: {sorted(removed)}")
        elif removed:
            w(f"      removed (first 5): {sorted(removed)[:5]} ...")
        if changed:
            field_counts = Counter()
            for eid, diff in changed.items():
                for field in diff:
                    field_counts[field] += 1
            w(f"      changed fields: {dict(field_counts.most_common(15))}")
    w()

    # ---- V3 coverage ----
    w("=" * 78)
    w("V3 — COVERAGE: JSON vs EVENTS")
    w("=" * 78)
    w(f"  JSON union:                 {len(json_union)}")
    w(f"  JSON intersection:          {len(json_intersection)}")
    w(f"  Events union:               {len(event_union)}")
    w(f"  In both:                    {len(in_both)}")
    w(f"  Only in JSON (silent):      {len(only_json)}")
    w(f"  Only in events (filtered?): {len(only_events)}")
    w()

    # ---- V4 silent entities ----
    w("=" * 78)
    w("V4 — SILENT ENTITIES (in JSON but never emitted events)")
    w("=" * 78)
    if not only_json:
        w("  (none)")
    else:
        silent_props = {}
        for day in reversed(days_sorted):
            for eid in only_json:
                if eid in day_data[day]["entities"] and eid not in silent_props:
                    silent_props[eid] = day_data[day]["entities"][eid]

        n = len(silent_props)
        disabled = sum(1 for p in silent_props.values() if p.get("disabled"))
        hidden = sum(1 for p in silent_props.values() if p.get("hidden"))
        w(f"  n = {n}")
        w(f"  disabled=true:  {disabled} ({100*disabled/n:.1f}%)")
        w(f"  hidden=true:    {hidden} ({100*hidden/n:.1f}%)")
        w()

        cat_counts = Counter(p.get("entity_category") for p in silent_props.values())
        w(f"  entity_category distribution:")
        for cat, c in cat_counts.most_common():
            w(f"    {str(cat):20s} {c}")
        w()

        plat_counts = Counter(p.get("platform") for p in silent_props.values())
        w(f"  platform distribution (top 10):")
        for plat, c in plat_counts.most_common(10):
            w(f"    {str(plat):25s} {c}")
        w()

        dom_counts = Counter(p.get("domain") for p in silent_props.values())
        w(f"  domain distribution (top 15):")
        for dom, c in dom_counts.most_common(15):
            w(f"    {str(dom):15s} {c}")
        w()

        # The key hypothesis: silent = disabled
        # Check: of disabled entities, what fraction are silent?
        all_entities_seen = {}
        for day in days_sorted:
            for eid, p in day_data[day]["entities"].items():
                if eid not in all_entities_seen:
                    all_entities_seen[eid] = p
        disabled_total = sum(1 for p in all_entities_seen.values() if p.get("disabled"))
        disabled_silent = sum(1 for eid in only_json
                              if all_entities_seen.get(eid, {}).get("disabled"))
        w(f"  Of ALL entities ever in JSON: disabled={disabled_total}/{len(all_entities_seen)}")
        w(f"  Of silent entities: disabled={disabled_silent}/{n}")
        if disabled_total:
            w(f"  => disabled entities that are silent: "
              f"{disabled_silent}/{disabled_total} ({100*disabled_silent/max(disabled_total,1):.1f}%)")
        w()

        w("  Sample 15 silent entities:")
        for eid in sorted(silent_props)[:15]:
            p = silent_props[eid]
            w(f"    {eid}: disabled={p.get('disabled')} hidden={p.get('hidden')} "
              f"cat={p.get('entity_category')} platform={p.get('platform')} "
              f"domain={p.get('domain')}")
    w()

    # ---- V5 filtered entities ----
    w("=" * 78)
    w("V5 — FILTERED ENTITIES (in events but NOT in any JSON snapshot)")
    w("=" * 78)
    if not only_events:
        w("  (none)")
    else:
        dom_counts = Counter(eid.split(".")[0] for eid in only_events if "." in eid)
        w(f"  n = {len(only_events)}")
        w(f"  domain distribution (top 20):")
        for dom, c in dom_counts.most_common(20):
            w(f"    {str(dom):15s} {c}")
        w()

        ru_entity_ids = set()
        for day in days_sorted:
            for ru in day_data[day]["registry_updates"]:
                if ru["entity_id"]:
                    ru_entity_ids.add(ru["entity_id"])
        in_ru = only_events & ru_entity_ids
        w(f"  Have entity_registry_updated events: {len(in_ru)}/{len(only_events)}")
        w()

        # Do any of these appear in JSON at all?
        w(f"  Sample 20:")
        for eid in sorted(only_events)[:20]:
            w(f"    {eid}")
    w()

    # ---- V6 registry_updated events schema ----
    w("=" * 78)
    w("V6 — entity_registry_updated EVENTS — SCHEMA ANALYSIS")
    w("=" * 78)
    all_ru = []
    for day in days_sorted:
        all_ru.extend(day_data[day]["registry_updates"])

    w(f"  Total: {len(all_ru)}")
    if all_ru:
        actions = Counter(ru["action"] for ru in all_ru)
        w(f"  actions: {dict(actions)}")
        w()

        change_key_counts = Counter()
        nested_counts = defaultdict(Counter)
        for ru in all_ru:
            changes = ru.get("changes")
            if isinstance(changes, dict):
                for k, v in changes.items():
                    change_key_counts[k] += 1
                    if isinstance(v, dict):
                        for nk in v:
                            nested_counts[k][nk] += 1
        w(f"  change keys (top 20):")
        for k, c in change_key_counts.most_common(20):
            w(f"    {str(k):30s} {c}")
        w()
        w(f"  nested keys per change type:")
        for k, nc in nested_counts.items():
            w(f"    {k}: {dict(nc.most_common(10))}")
        w()

        w("  sample 5 events:")
        for ru in all_ru[:5]:
            w(f"    ts={ru['ts']}  entity={ru['entity_id']}  action={ru['action']}")
            w(f"      changes={json.dumps(ru['changes'])[:300]}")
    w()

    # ---- V7 cross-check ----
    w("=" * 78)
    w("V7 — CROSS-CHECK: JSON DIFFS vs REGISTRY_UPDATED EVENTS")
    w("=" * 78)
    if len(days_sorted) < 2:
        w("  (need >=2 days)")
    else:
        total_changed = total_added = total_removed = 0
        total_changed_matched = total_added_matched = total_removed_matched = 0

        for i in range(1, len(days_sorted)):
            prev_day = days_sorted[i - 1]
            curr_day = days_sorted[i]
            prev_e = day_data[prev_day]["entities"]
            curr_e = day_data[curr_day]["entities"]
            added, removed, changed = diff_entities(prev_e, curr_e)
            if not (added or removed or changed):
                continue

            ru_entities = {}
            for ru in day_data[curr_day]["registry_updates"]:
                if ru["entity_id"]:
                    ru_entities[ru["entity_id"]] = ru

            added_matched = added & set(ru_entities.keys())
            removed_matched = removed & set(ru_entities.keys())
            changed_matched = set(changed.keys()) & set(ru_entities.keys())

            total_changed += len(changed); total_changed_matched += len(changed_matched)
            total_added += len(added); total_added_matched += len(added_matched)
            total_removed += len(removed); total_removed_matched += len(removed_matched)

            if not (added or removed or changed):
                continue

            w(f"\n  {prev_day} -> {curr_day}:")
            w(f"    added={len(added)} (matched={len(added_matched)})  "
              f"removed={len(removed)} (matched={len(removed_matched)})  "
              f"changed={len(changed)} (matched={len(changed_matched)})")

            changed_unmatched = set(changed.keys()) - set(ru_entities.keys())
            if changed_unmatched and len(changed_unmatched) <= 5:
                w(f"      unmatched changed: {sorted(changed_unmatched)}")

            # For matched entities, compare change fields
            if changed_matched:
                field_aligned = 0
                for eid in changed_matched:
                    ru = ru_entities[eid]
                    ru_keys = set((ru.get("changes") or {}).keys())
                    json_keys = set(changed[eid].keys())
                    if ru_keys & json_keys:
                        field_aligned += 1
                w(f"      of matched changed, {field_aligned} have field overlap")

        w()
        w(f"  Totals: changed={total_changed} (matched {total_changed_matched}, "
          f"{100*total_changed_matched/max(total_changed,1):.1f}%)")
        w(f"          added={total_added} (matched {total_added_matched})")
        w(f"          removed={total_removed} (matched {total_removed_matched})")
    w()

    # ---- V8 CSV exploration ----
    w("=" * 78)
    w("V8 — CSV FILES (first 3 days)")
    w("=" * 78)
    for day in days_sorted[:3]:
        for csv_info in day_data[day]["csv_samples"]:
            w(f"\n  Day {day}, file: {csv_info['name']}")
            if "error" in csv_info:
                w(f"    error: {csv_info['error']}")
            else:
                w(f"    header: {csv_info['header']}")
                for row in csv_info["sample_rows"]:
                    w(f"    row: {row[:10]}{'...' if len(row) > 10 else ''}")
    w()

    # ---- write outputs ----
    txt = "\n".join(L)
    with open(args.out_txt, "w", encoding="utf-8") as f:
        f.write(txt)

    summary = {
        "days": len(days_sorted),
        "day_list": days_sorted,
        "json_entities_union": len(json_union),
        "json_entities_intersection": len(json_intersection),
        "event_entities_union": len(event_union),
        "in_both": len(in_both),
        "only_json": len(only_json),
        "only_events": len(only_events),
        "registry_update_events_total": len(all_ru),
    }
    with open(args.out_json, "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2)

    print(f"\nReport: {args.out_txt}", file=sys.stderr)
    print(f"JSON:   {args.out_json}", file=sys.stderr)


if __name__ == "__main__":
    main()