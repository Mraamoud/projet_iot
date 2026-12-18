#!/usr/bin/env python3
"""
verify_registry.py — Comprehensive verification of the registry JSON snapshots
and their relationship to the HA event stream.

This is a merge of the 4 verification scripts run during Phase 2 exploration:

    verify_registry.py     (V1-V8 basic checks)
    verify_registry_v2.py  (unique_id handling, multi-hypothesis V4)
    verify_registry_v3.py  (device variation, hidden variation)
    verify_registry_v4.py  (hidden × events interaction)

All checks are answered in one pass over the JSON snapshots and one streaming
pass over the events (the state_changed timestamps are only tracked for the
entities that the H2 shadow-twin check needs — see `stream_events`).

Checks
------
Registry / coverage
  V1    JSON snapshot inventory (per day: entity/device/area counts + claims)
  V2    Entity day-to-day diffs (by entity_id AND by unique_id)
  V2b   unique_id uniqueness across corpus (rename/reuse detection)
  V3    Coverage: JSON entity union vs events entity union
  V4    Silent entities — five hypotheses (disabled/hidden/category/state/RU)
  V5    Entities in events but not in JSON (filtered set)
  V6    entity_registry_updated event schema
  V7    Cross-check: JSON diffs vs entity_registry_updated
  V8    CSV peek

Device-level
  D1    Device field variation across days
  D2    Devices added / removed
  H1    `hidden` field variation on entities across days

Hidden × events
  H2    Do hidden entities emit events? what types? shadow twins?

Usage
-----
    python3 verify_registry.py /path/to/corpus_root
    python3 verify_registry.py /path/to/corpus_root --limit 3       # smoke test
    python3 verify_registry.py /path/to/corpus_root --skip-events   # JSON-only, fast

Outputs
-------
    registry_verification.txt   — human-readable report
    registry_verification.json  — machine-readable summary   ← remove this line

"""

import argparse
import csv
import json
import sys
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path


# ============================================================
# Data loading — JSON snapshots
# ============================================================

def iter_day_folders(root: Path):
    """Yield one dict per day folder describing the files it contains."""
    for folder in sorted(root.iterdir()):
        if not folder.is_dir():
            continue
        events_files = (list(folder.glob("events-*.jsonl"))
                        + list(folder.glob("events-*.jsonl.txt")))
        json_files = list(folder.glob("devices-*.json"))
        csv_files = list(folder.glob("*.csv"))
        yield {
            "day": folder.name,
            "events": events_files[0] if events_files else None,
            "devices_json": json_files[0] if json_files else None,
            "csvs": csv_files,
        }


def load_snapshot(path: Path) -> dict:
    """
    Parse one devices-*.json file.

    Returns a dict with:
      - generated_at:  ISO timestamp of the snapshot
      - ha_version:    HA version from the snapshot header
      - counts:        the counts{} block as-reported
      - areas:         {area_id: name}
      - devices:       {device_id: {name, protocol, manufacturer, model,
                                    sw_version, area_id, via_device_id,
                                    disabled, identifiers, ...}}
      - entities_eid:  {entity_id: record}   — indexed by entity_id
      - entities_uid:  {unique_id: record}   — indexed by unique_id
      - dup_uids:      list of (uid, eid1, eid2) within-snapshot collisions
      - no_uid_count:  count of entities without a unique_id

    Records in `entities_eid` and `entities_uid` are the same dicts (the same
    object is inserted into both indices).
    """
    snap = json.loads(path.read_text(encoding="utf-8"))

    area_name_to_id = {}
    for a in snap.get("areas", []):
        if a.get("area_id") and a.get("name"):
            area_name_to_id[a["name"]] = a["area_id"]

    areas = {a["area_id"]: a["name"]
             for a in snap.get("areas", [])
             if a.get("area_id")}

    entities_by_eid = {}
    entities_by_uid = {}
    devices = {}
    dup_uids = []
    no_uid_count = 0

    for dev in snap.get("devices", []):
        did = dev.get("device_id")
        dev_area_name = dev.get("area")
        dev_area_id = area_name_to_id.get(dev_area_name) if dev_area_name else None

        if did:
            devices[did] = {
                "device_id": did,
                "name": dev.get("name"),
                "original_name": dev.get("original_name"),
                "protocol": dev.get("protocol"),
                "integrations": tuple(sorted(dev.get("integrations") or [])),
                "manufacturer": dev.get("manufacturer"),
                "model": dev.get("model"),
                "model_id": dev.get("model_id"),
                "sw_version": dev.get("sw_version"),
                "hw_version": dev.get("hw_version"),
                "serial_number": dev.get("serial_number"),
                "area_name": dev_area_name,
                "area_id": dev_area_id,
                "via_device_id": dev.get("via_device_id"),
                "disabled": dev.get("disabled"),
                "entry_type": dev.get("entry_type"),
                "identifiers": tuple(
                    tuple(i) if isinstance(i, list) else str(i)
                    for i in (dev.get("identifiers") or [])
                ),
                "connections": tuple(
                    tuple(c) if isinstance(c, list) else str(c)
                    for c in (dev.get("connections") or [])
                ),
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
                "own_area_id": own_area_id,
                "resolved_area_id": own_area_id or dev_area_id,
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

    return {
        "generated_at": snap.get("generated_at"),
        "ha_version": snap.get("ha_version"),
        "counts": snap.get("counts"),
        "areas": areas,
        "devices": devices,
        "entities_eid": entities_by_eid,
        "entities_uid": entities_by_uid,
        "dup_uids": dup_uids,
        "no_uid_count": no_uid_count,
    }


# ============================================================
# Data loading — events (streaming)
# ============================================================

def _extract_event_entity_ids(data):
    """
    Extract entity_ids referenced by an event's `data` field.

    Handles:
      - scalar `data.entity_id`
      - list   `data.entity_id`
      - scalar `data.service_data.entity_id`
      - list   `data.service_data.entity_id`
    """
    eids = []
    eid = data.get("entity_id")
    if isinstance(eid, str) and eid:
        eids.append(eid)
    elif isinstance(eid, list):
        eids.extend(e for e in eid if isinstance(e, str) and e)

    sd = data.get("service_data")
    if isinstance(sd, dict):
        e2 = sd.get("entity_id")
        if isinstance(e2, str) and e2:
            eids.append(e2)
        elif isinstance(e2, list):
            eids.extend(e for e in e2 if isinstance(e, str) and e)
    return eids


def _parse_ts_float(ts: str):
    """Parse an ISO timestamp to seconds-since-epoch. Returns None on failure."""
    try:
        return datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp()
    except Exception:
        return None


def stream_events(root: Path, entities_of_interest: set) -> dict:
    """
    Single streaming pass over all events-*.jsonl files.

    Aggregates:
      - registry_updates:    list of entity_registry_updated payloads
      - event_entity_ids:    set of entity_ids that appear in any event
      - entity_event_types:  Counter[(eid, event_type)] — total per pair
      - state_changed_ts:    {eid: [float_ts, ...]} for eids in
                             `entities_of_interest` only (memory optimisation —
                             see below)

    Memory note:
      Only `entities_of_interest` have their state_changed timestamps retained.
      `entities_of_interest` is constructed by the caller as "hidden entities +
      their visible siblings on the same device" — the set the H2 shadow-twin
      check needs. That's ~150 entities on this corpus, ~20–30 MB of timestamps.
      Storing state_changed ts for all ~2188 entities would be ~400 MB — we
      avoid that.
    """
    registry_updates = []
    event_entity_ids = set()
    entity_event_types = Counter()
    state_changed_ts = defaultdict(list)

    paths = sorted(root.glob("*/events-*.jsonl")) + sorted(root.glob("*/events-*.jsonl.txt"))
    for fpath in paths:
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

                    et = obj.get("event_type")
                    data = obj.get("data") or {}
                    ts = obj.get("time_fired")

                    for e in _extract_event_entity_ids(data):
                        event_entity_ids.add(e)
                        if et:
                            entity_event_types[(e, et)] += 1
                        if et == "state_changed" and ts and e in entities_of_interest:
                            ts_float = _parse_ts_float(ts)
                            if ts_float is not None:
                                state_changed_ts[e].append(ts_float)

                    if et == "entity_registry_updated":
                        registry_updates.append({
                            "entity_id": data.get("entity_id"),
                            "action": data.get("action"),
                            "changes": data.get("changes"),
                            "ts": ts,
                        })
        except Exception as e:
            print(f"[!] {fpath}: {e}", file=sys.stderr)

    return {
        "registry_updates": registry_updates,
        "event_entity_ids": event_entity_ids,
        "entity_event_types": entity_event_types,
        "state_changed_ts": dict(state_changed_ts),
    }


# ============================================================
# Report builder
# ============================================================

class Report:
    """Line-oriented report builder. `heading()` adds the ==== separators."""

    def __init__(self):
        self.lines = []

    def w(self, s=""):
        self.lines.append(str(s))

    def heading(self, text):
        self.w()
        self.w("=" * 78)
        self.w(text)
        self.w("=" * 78)

    def text(self):
        return "\n".join(self.lines)


# ============================================================
# Diff helper
# ============================================================

def diff_by_key(prev: dict, curr: dict, exclude=()):
    """
    Compare two dicts of {key: {field: value}}.

    Returns (added, removed, changed):
      added:   set of keys in curr not in prev
      removed: set of keys in prev not in curr
      changed: {key: {field: (prev_val, curr_val)}} for keys in both where any
               non-excluded field differs

    `exclude` — fields to ignore in comparison. We typically exclude:
      - "state"     — changes constantly, not a config change
      - "entity_id" — for the by-unique_id diff, since entity_id IS the thing
                      a rename changes (handled separately by the rename check)
    """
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
            if p.get(field) != c.get(field):
                diff[field] = (p.get(field), c.get(field))
        if diff:
            changed[k] = diff
    return added, removed, changed


# ============================================================
# Checks
# ============================================================

def check_v1_inventory(report, day_snapshots, days_sorted):
    report.heading("V1 — JSON SNAPSHOT INVENTORY")
    for day in days_sorted:
        snap = day_snapshots[day]
        counts = snap.get("counts") or {}
        report.w(f"  {day}: eid={len(snap['entities_eid']):5d} "
                 f"uid={len(snap['entities_uid']):5d} "
                 f"no_uid={snap['no_uid_count']} dup_uid={len(snap['dup_uids'])} "
                 f"dev={len(snap['devices']):3d}  "
                 f"claimed_ent={counts.get('entities')} "
                 f"filt_ent={counts.get('filtered_entities')} "
                 f"gen={snap['generated_at']}")


def check_v2_entity_diffs(report, day_snapshots, days_sorted):
    report.heading("V2 — ENTITY DAY-TO-DAY DIFFS (by entity_id AND unique_id)")
    report.w("  Interpretation:")
    report.w("    eid-added but NOT uid-added   → rename targets (same entity, new eid)")
    report.w("    uid-changed (entity_id field) → rename")
    report.w("    both added + both removed     → truly new/removed entity")

    total_renames = []
    for i in range(1, len(days_sorted)):
        prev_day = days_sorted[i - 1]
        curr_day = days_sorted[i]
        prev = day_snapshots[prev_day]
        curr = day_snapshots[curr_day]

        a_e, r_e, c_e = diff_by_key(prev["entities_eid"], curr["entities_eid"],
                                     exclude=("state",))
        a_u, r_u, c_u = diff_by_key(prev["entities_uid"], curr["entities_uid"],
                                     exclude=("state", "entity_id"))

        # Rename detection: uid stable, eid changed
        renames = {}
        for uid in set(prev["entities_uid"]) & set(curr["entities_uid"]):
            peid = prev["entities_uid"][uid]["entity_id"]
            ceid = curr["entities_uid"][uid]["entity_id"]
            if peid != ceid:
                renames[uid] = (peid, ceid)
                total_renames.append((prev_day, curr_day, uid, peid, ceid))

        if not (a_e or r_e or c_e or a_u or r_u or c_u or renames):
            continue

        report.w(f"\n  {prev_day} -> {curr_day}:")
        report.w(f"    by entity_id:  added={len(a_e):3d} removed={len(r_e):3d} changed={len(c_e):3d}")
        report.w(f"    by unique_id:  added={len(a_u):3d} removed={len(r_u):3d} changed={len(c_u):3d}")
        report.w(f"    renames:       {len(renames)}")
        if renames:
            for uid, (pe, ce) in list(renames.items())[:5]:
                report.w(f"      {uid}: {pe} -> {ce}")
        if len(a_e) != len(a_u):
            report.w(f"    NOTE: eid-added={len(a_e)} vs uid-added={len(a_u)} "
                     f"(diff {len(a_e) - len(a_u)} — likely rename targets)")
        if c_e:
            field_counts = Counter()
            for eid, diff in c_e.items():
                for field in diff:
                    field_counts[field] += 1
            report.w(f"    changed fields: {dict(field_counts.most_common(10))}")

    report.w()
    report.w(f"  TOTAL RENAMES ACROSS CORPUS: {len(total_renames)}")


def check_v2b_unique_id(report, day_snapshots, days_sorted):
    report.heading("V2b — UNIQUE_ID UNIQUENESS ACROSS CORPUS")
    uid_to_eids = defaultdict(set)
    eid_to_uids = defaultdict(set)
    for day in days_sorted:
        snap = day_snapshots[day]
        for uid, rec in snap["entities_uid"].items():
            uid_to_eids[uid].add(rec["entity_id"])
        for eid, rec in snap["entities_eid"].items():
            if rec.get("unique_id"):
                eid_to_uids[eid].add(rec["unique_id"])

    renamed_uids = {u: e for u, e in uid_to_eids.items() if len(e) > 1}
    reused_eids = {e: u for e, u in eid_to_uids.items() if len(u) > 1}

    report.w(f"  unique_ids mapping to >1 entity_id (renames): {len(renamed_uids)}")
    for uid, eids in list(renamed_uids.items())[:20]:
        report.w(f"    {uid}: {sorted(eids)}")
    report.w(f"  entity_ids mapping to >1 unique_id (device swaps): {len(reused_eids)}")
    for eid, uids in list(reused_eids.items())[:20]:
        report.w(f"    {eid}: {sorted(uids)}")

    return renamed_uids, reused_eids


def check_v3_coverage(report, day_snapshots, days_sorted, event_entity_ids):
    report.heading("V3 — COVERAGE: JSON vs EVENTS")
    json_union = set()
    for day in days_sorted:
        json_union |= set(day_snapshots[day]["entities_eid"].keys())

    in_both = json_union & event_entity_ids
    only_json = json_union - event_entity_ids
    only_events = event_entity_ids - json_union

    report.w(f"  JSON union:            {len(json_union)}")
    report.w(f"  Events union:          {len(event_entity_ids)}")
    report.w(f"  In both:               {len(in_both)}")
    report.w(f"  Only in JSON:          {len(only_json)}")
    report.w(f"  Only in events:        {len(only_events)}")

    return json_union, only_json, only_events, in_both


def check_v4_silent(report, day_snapshots, days_sorted, only_json,
                    event_entity_ids, entity_event_types, registry_updates):
    report.heading("V4 — SILENT ENTITIES — FIVE HYPOTHESES")

    # Latest known record per entity across the corpus
    all_seen = {}
    for day in days_sorted:
        for eid, rec in day_snapshots[day]["entities_eid"].items():
            all_seen[eid] = rec

    silent_props = {eid: all_seen.get(eid) for eid in only_json if all_seen.get(eid)}
    nonsilent_props = {eid: all_seen[eid] for eid in all_seen if eid not in only_json}
    n = len(silent_props)

    report.w(f"  Silent n = {n}")
    report.w()

    # Hypothesis A — disabled
    silent_disabled = sum(1 for p in silent_props.values() if p.get("disabled")) # type: ignore
    disabled_total = sum(1 for p in all_seen.values() if p.get("disabled"))
    disabled_nonsilent = disabled_total - silent_disabled

    report.w(f"  Hypothesis A — disabled")
    report.w(f"    silent & disabled:       {silent_disabled}/{n}  "
             f"({100 * silent_disabled / max(n, 1):.1f}%)")
    report.w(f"    disabled total:          {disabled_total}")
    report.w(f"    disabled → silent:       {silent_disabled}/{disabled_total}  "
             f"({100 * silent_disabled / max(disabled_total, 1):.1f}%)")
    report.w(f"    disabled BUT emitting:   {disabled_nonsilent}  ← anomaly")
    report.w()

    # Hypothesis B — hidden
    silent_hidden = sum(1 for p in silent_props.values() if p.get("hidden")) # type: ignore
    all_hidden = sum(1 for p in all_seen.values() if p.get("hidden"))
    report.w(f"  Hypothesis B — hidden")
    report.w(f"    silent & hidden:  {silent_hidden}/{n}  "
             f"({100 * silent_hidden / max(n, 1):.1f}%)")
    report.w(f"    all hidden:       {all_hidden}")
    report.w()

    # Hypothesis C — entity_category
    c_silent = Counter(p.get("entity_category") for p in silent_props.values()) # type: ignore
    c_nonsilent = Counter(p.get("entity_category") for p in nonsilent_props.values())
    report.w(f"  Hypothesis C — entity_category")
    report.w(f"    silent:     {dict(c_silent)}")
    report.w(f"    non-silent: {dict(c_nonsilent)}")
    report.w()

    # Hypothesis D — state field
    def state_bucket(p):
        st = p.get("state")
        if st is None:
            return "<null>"
        if st in ("unavailable", "unknown"):
            return st
        return "<value>"

    d_silent = Counter(state_bucket(p) for p in silent_props.values())
    d_nonsilent = Counter(state_bucket(p) for p in nonsilent_props.values())
    report.w(f"  Hypothesis D — state field in JSON")
    report.w(f"    silent:     {dict(d_silent)}")
    report.w(f"    non-silent: {dict(d_nonsilent)}")
    report.w()

    # Hypothesis E — registry_updated presence
    ru_eids = {ru["entity_id"] for ru in registry_updates if ru["entity_id"]}
    e_silent = len(set(silent_props) & ru_eids)
    e_nonsilent = len(set(nonsilent_props) & ru_eids)
    report.w(f"  Hypothesis E — entity_registry_updated presence")
    report.w(f"    silent with RU:      {e_silent}/{n}")
    report.w(f"    non-silent with RU:  {e_nonsilent}/{len(nonsilent_props)}")
    report.w()

    # Anomaly detail — disabled but emitting
    if disabled_nonsilent > 0:
        report.w(f"  ANOMALY DETAIL — disabled but emitting ({disabled_nonsilent})")
        disabled_nonsilent_eids = [eid for eid, p in all_seen.items()
                                    if p.get("disabled") and eid in event_entity_ids]
        for eid in sorted(disabled_nonsilent_eids)[:30]:
            p = all_seen.get(eid, {})
            etypes = Counter()
            for (e, et), cnt in entity_event_types.items():
                if e == eid:
                    etypes[et] += cnt
            report.w(f"    {eid}")
            report.w(f"      cat={p.get('entity_category')} "
                     f"platform={p.get('platform')} domain={p.get('domain')}")
            report.w(f"      event types: {dict(etypes.most_common(5))}")


def check_v5_filtered(report, only_events):
    report.heading(f"V5 — ENTITIES IN EVENTS BUT NOT IN JSON (n={len(only_events)})")
    if not only_events:
        report.w("  (none)")
        return
    dom_counts = Counter(eid.split(".")[0] for eid in only_events if "." in eid)
    report.w(f"  domain distribution (top 20):")
    for dom, c in dom_counts.most_common(20):
        report.w(f"    {str(dom):15s} {c}")
    report.w()
    report.w(f"  Sample 20:")
    for eid in sorted(only_events)[:20]:
        report.w(f"    {eid}")


def check_v6_ru_schema(report, registry_updates):
    report.heading("V6 — entity_registry_updated SCHEMA")
    report.w(f"  Total: {len(registry_updates)}")
    if not registry_updates:
        return

    actions = Counter(ru["action"] for ru in registry_updates)
    report.w(f"  actions: {dict(actions)}")
    report.w()

    change_keys = Counter()
    nested_counts = defaultdict(Counter)
    for ru in registry_updates:
        ch = ru.get("changes")
        if isinstance(ch, dict):
            for k, v in ch.items():
                change_keys[k] += 1
                if isinstance(v, dict):
                    for nk in v:
                        nested_counts[k][nk] += 1

    report.w(f"  change keys (top 20):")
    for k, c in change_keys.most_common(20):
        report.w(f"    {str(k):30s} {c}")
    report.w()
    report.w(f"  nested keys per change type:")
    for k, nc in nested_counts.items():
        report.w(f"    {k}: {dict(nc.most_common(10))}")
    report.w()
    report.w("  sample 5 events:")
    for ru in registry_updates[:5]:
        report.w(f"    ts={ru['ts']} entity={ru['entity_id']} action={ru['action']}")
        report.w(f"      changes={json.dumps(ru['changes'])[:300]}")


def check_v7_cross_check(report, day_snapshots, days_sorted, ru_by_day):
    report.heading("V7 — CROSS-CHECK: JSON DIFFS vs REGISTRY_UPDATED")
    if len(days_sorted) < 2:
        report.w("  (need >= 2 days)")
        return

    total_a_u = total_r_u = total_c_u = 0
    total_a_match = total_r_match = total_c_match = 0

    for i in range(1, len(days_sorted)):
        prev_day = days_sorted[i - 1]
        curr_day = days_sorted[i]
        prev = day_snapshots[prev_day]
        curr = day_snapshots[curr_day]

        a_u, r_u, c_u = diff_by_key(prev["entities_uid"], curr["entities_uid"],
                                     exclude=("state", "entity_id"))
        if not (a_u or r_u or c_u):
            continue

        ru_this_day = ru_by_day.get(curr_day, [])
        ru_eids = {ru["entity_id"] for ru in ru_this_day if ru["entity_id"]}

        added_eids = {curr["entities_uid"][u]["entity_id"]
                      for u in a_u if u in curr["entities_uid"]}
        removed_eids = {prev["entities_uid"][u]["entity_id"]
                        for u in r_u if u in prev["entities_uid"]}
        changed_eids = {curr["entities_uid"][u]["entity_id"]
                        for u in c_u if u in curr["entities_uid"]}

        am = len(added_eids & ru_eids)
        rm = len(removed_eids & ru_eids)
        cm = len(changed_eids & ru_eids)

        total_a_u += len(a_u); total_a_match += am
        total_r_u += len(r_u); total_r_match += rm
        total_c_u += len(c_u); total_c_match += cm

        report.w(f"  {prev_day} -> {curr_day}: "
                 f"uid-added={len(a_u)}(matched {am})  "
                 f"uid-removed={len(r_u)}(matched {rm})  "
                 f"uid-changed={len(c_u)}(matched {cm})")

    report.w()
    report.w(f"  TOTALS: added={total_a_u} (matched {total_a_match}, "
             f"{100 * total_a_match / max(total_a_u, 1):.0f}%)")
    report.w(f"          removed={total_r_u} (matched {total_r_match})")
    report.w(f"          changed={total_c_u} (matched {total_c_match}, "
             f"{100 * total_c_match / max(total_c_u, 1):.0f}%)")


def check_v8_csv(report, days_info):
    report.heading("V8 — CSV PEEK")
    found = False
    for d in days_info[:3]:
        for c in d["csvs"][:1]:
            found = True
            try:
                with c.open("r", encoding="utf-8-sig", errors="replace", newline="") as fh:
                    reader = csv.reader(fh)
                    header = next(reader, None)
                    rows = []
                    for i, row in enumerate(reader):
                        if i >= 2:
                            break
                        rows.append(row)
                report.w(f"  Day {d['day']}, file: {c.name}")
                report.w(f"    header: {header}")
                for row in rows:
                    report.w(f"    row: {row[:10]}{'...' if len(row) > 10 else ''}")
            except Exception as e:
                report.w(f"  Day {d['day']}, file: {c.name}: error {e}")
    if not found:
        report.w("  (no CSV files found)")


def check_d1_d2_device(report, day_snapshots, days_sorted):
    report.heading("D1 — DEVICE FIELD VARIATION")
    device_field_changes = defaultdict(list)
    devices_added = []
    devices_removed = []

    for i in range(1, len(days_sorted)):
        prev_day = days_sorted[i - 1]
        curr_day = days_sorted[i]
        prev = day_snapshots[prev_day]["devices"]
        curr = day_snapshots[curr_day]["devices"]

        for did in set(curr) - set(prev):
            devices_added.append((curr_day, did))
        for did in set(prev) - set(curr):
            devices_removed.append((curr_day, did))
        for did in set(prev) & set(curr):
            p, c = prev[did], curr[did]
            for field in p:
                if field == "device_id":
                    continue
                if p[field] != c[field]:
                    device_field_changes[field].append((curr_day, did, p[field], c[field]))

    if not device_field_changes:
        report.w("  No device field changes across the window.")
        report.w("  => Device-level versioning NOT justified.")
    else:
        total = sum(len(v) for v in device_field_changes.values())
        report.w(f"  {len(device_field_changes)} distinct field(s) changed, "
                 f"{total} total change(s)")
        for field, changes in sorted(device_field_changes.items(),
                                      key=lambda x: -len(x[1])):
            report.w(f"\n  field: {field}  ({len(changes)} change(s))")
            for day, did, old, new in changes[:5]:
                report.w(f"    {day}  {did[:20]}...  "
                         f"{repr(old)[:60]} -> {repr(new)[:60]}")
            if len(changes) > 5:
                report.w(f"    ... and {len(changes) - 5} more")
        report.w()
        report.w("  => Device-level versioning IS justified.")

    report.heading("D2 — DEVICES ADDED / REMOVED")
    report.w(f"  Devices added:   {len(devices_added)}")
    for day, did in devices_added[:10]:
        report.w(f"    {day}  {did}")
    report.w(f"  Devices removed: {len(devices_removed)}")
    for day, did in devices_removed[:10]:
        report.w(f"    {day}  {did}")

    return device_field_changes, devices_added, devices_removed


def check_h1_hidden_variation(report, day_snapshots, days_sorted):
    report.heading("H1 — `hidden` FIELD VARIATION")
    hidden_changes = []
    for i in range(1, len(days_sorted)):
        prev_day = days_sorted[i - 1]
        curr_day = days_sorted[i]
        prev = day_snapshots[prev_day]["entities_eid"]
        curr = day_snapshots[curr_day]["entities_eid"]
        for eid in set(prev) & set(curr):
            if prev[eid].get("hidden") != curr[eid].get("hidden"):
                hidden_changes.append((curr_day, eid,
                                       prev[eid].get("hidden"),
                                       curr[eid].get("hidden")))

    if not hidden_changes:
        report.w("  `hidden` never changes across the window.")
    else:
        report.w(f"  {len(hidden_changes)} hidden-change event(s):")
        for day, eid, old, new in hidden_changes[:40]:
            report.w(f"    {day}  {eid}:  {old} -> {new}")
        if len(hidden_changes) > 40:
            report.w(f"    ... and {len(hidden_changes) - 40} more")

    return hidden_changes


def check_h2_hidden_events(report, day_snapshots, days_sorted, events_data):
    report.heading("H2 — HIDDEN × EVENTS INTERACTION")

    latest = day_snapshots[days_sorted[-1]] if days_sorted else {"entities_eid": {}}
    hidden_entities = {eid: rec for eid, rec in latest["entities_eid"].items()
                       if rec.get("hidden")}

    report.w(f"  Hidden entities (from latest snapshot): {len(hidden_entities)}")
    report.w()

    if not hidden_entities:
        report.w("  (no hidden entities)")
        return

    event_entity_ids = events_data["event_entity_ids"]
    entity_event_types = events_data["entity_event_types"]
    state_changed_ts = events_data["state_changed_ts"]

    # 1. Do hidden entities emit events?
    hidden_emitters = {eid for eid in hidden_entities if eid in event_entity_ids}
    report.w(f"  Do hidden entities emit events?")
    report.w(f"    hidden entities that emit: "
             f"{len(hidden_emitters)}/{len(hidden_entities)}")
    report.w()

    if not hidden_emitters:
        report.w("  (none emit)")
        return

    # 2. Event type breakdown
    hidden_event_types = Counter()
    for eid in hidden_emitters:
        for (e, et), cnt in entity_event_types.items():
            if e == eid:
                hidden_event_types[et] += cnt
    report.w(f"  Event types emitted by hidden entities (top 10):")
    for et, c in hidden_event_types.most_common(10):
        report.w(f"    {str(et):30s} {c}")
    report.w()

    # 3. Domain breakdown
    dom = Counter(hidden_entities[e].get("domain") for e in hidden_emitters)
    report.w(f"  Domains of hidden entities that emit:")
    for d, c in dom.most_common(10):
        report.w(f"    {str(d):20s} {c}")
    report.w()

    # 4. Shadow twin detection
    visible_by_device = defaultdict(set)
    for eid, rec in latest["entities_eid"].items():
        if not rec.get("hidden"):
            did = rec.get("device_id")
            if did:
                visible_by_device[did].add(eid)

    report.w("  Shadow twin detection:")
    report.w("  (hidden entity state_changed mirrored by a visible sibling at "
             "~same ts?)")

    twins = 0
    checked = 0
    for eid in hidden_emitters:
        did = hidden_entities[eid].get("device_id")
        if not did:
            continue
        siblings = visible_by_device.get(did, set())
        if not siblings:
            continue
        hidden_ts = state_changed_ts.get(eid, [])
        if not hidden_ts:
            continue
        checked += 1

        # For the first 10 hidden state_changed events, does ANY sibling
        # have a state_changed within 100ms?
        sample = hidden_ts[:10]
        hits = 0
        for ts in sample:
            for sib in siblings:
                sib_ts = state_changed_ts.get(sib, [])
                if any(abs(s - ts) < 0.1 for s in sib_ts):
                    hits += 1
                    break
        if hits >= len(sample) * 0.8:
            twins += 1

    report.w(f"    hidden entities with ≥1 visible sibling on same device: {checked}")
    report.w(f"    ...of which ≥80% of state_changed are mirrored within 100ms: {twins}")
    report.w()

    # 5. Sample
    report.w("  Sample hidden entities and their siblings:")
    for eid in list(hidden_emitters)[:5]:
        did = hidden_entities[eid].get("device_id")
        sibs = list(visible_by_device.get(did, set()))[:5]
        n_events = sum(cnt for (e, et), cnt in entity_event_types.items() if e == eid)
        n_sc = len(state_changed_ts.get(eid, []))
        report.w(f"\n    hidden: {eid} "
                 f"(device={did}, platform={hidden_entities[eid].get('platform')})")
        report.w(f"      total events: {n_events}, state_changed: {n_sc}")
        report.w(f"      visible siblings: {sibs}")

    return hidden_emitters, twins, checked


# ============================================================
# Main
# ============================================================

def main():
    ap = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    ap.add_argument("root", help="corpus root directory")
    ap.add_argument("--out-txt", default="registry_verification.txt")
    ap.add_argument("--out-json", default="registry_verification.json")
    ap.add_argument("--limit", type=int, default=0,
                    help="smoke test: first N days only")
    ap.add_argument("--skip-events", action="store_true",
                    help="skip event-stream checks (JSON-only, fast)")
    args = ap.parse_args()

    root = Path(args.root).resolve()
    if not root.is_dir():
        print(f"not a directory: {root}", file=sys.stderr)
        sys.exit(1)

    days_info = list(iter_day_folders(root))
    if args.limit:
        days_info = days_info[:args.limit]
    print(f"Days to process: {len(days_info)}", file=sys.stderr)

    # ---- Load JSON snapshots ----
    day_snapshots = {}
    for i, d in enumerate(days_info):
        if d["devices_json"] and d["devices_json"].is_file():
            try:
                day_snapshots[d["day"]] = load_snapshot(d["devices_json"])
                print(f"  [{i + 1}/{len(days_info)}] {d['day']}: loaded",
                      file=sys.stderr)
            except Exception as e:
                print(f"  [!] {d['devices_json']}: {e}", file=sys.stderr)

    days_sorted = sorted(day_snapshots)
    if not days_sorted:
        print("No valid snapshots found.", file=sys.stderr)
        sys.exit(1)

    # ---- Determine entities of interest for state_changed tracking ----
    # H2 needs state_changed ts for hidden entities + their visible siblings.
    # Tracking only those avoids storing ~400 MB of ts for all 2188 entities.
    latest = day_snapshots[days_sorted[-1]]
    hidden_eids = {eid for eid, rec in latest["entities_eid"].items()
                   if rec.get("hidden")}
    hidden_devs = {latest["entities_eid"][eid].get("device_id")
                   for eid in hidden_eids
                   if latest["entities_eid"][eid].get("device_id")}
    entities_of_interest = set(hidden_eids)
    for eid, rec in latest["entities_eid"].items():
        if not rec.get("hidden") and rec.get("device_id") in hidden_devs:
            entities_of_interest.add(eid)

    print(f"Entities of interest for state_changed tracking: "
          f"{len(entities_of_interest)}", file=sys.stderr)

    # ---- Stream events (single pass) ----
    if args.skip_events:
        events_data = {
            "registry_updates": [],
            "event_entity_ids": set(),
            "entity_event_types": Counter(),
            "state_changed_ts": {},
        }
    else:
        print("Streaming events...", file=sys.stderr)
        events_data = stream_events(root, entities_of_interest)
        print(f"  {len(events_data['event_entity_ids'])} distinct entities in events",
              file=sys.stderr)
        print(f"  {len(events_data['registry_updates'])} registry_updated events",
              file=sys.stderr)

    # Group registry_updated by day for V7
    ru_by_day = defaultdict(list)
    for ru in events_data["registry_updates"]:
        if ru.get("ts"):
            try:
                ru_by_day[ru["ts"][:10]].append(ru)
            except Exception:
                pass

    # ---- Build report ----
    report = Report()
    report.heading("REGISTRY VERIFICATION REPORT")
    report.w(f"Corpus: {root}")
    report.w(f"Days:   {len(days_sorted)}")
    report.w(f"Mode:   {'JSON-only' if args.skip_events else 'Full'}")
    report.w()

    # Run checks (order mirrors the originals)
    check_v1_inventory(report, day_snapshots, days_sorted)
    check_v2_entity_diffs(report, day_snapshots, days_sorted)
    renamed_uids, reused_eids = check_v2b_unique_id(report, day_snapshots, days_sorted)

    if args.skip_events:
        report.heading("V3–V7 (SKIPPED — pass without --skip-events to run)")
        json_union, only_json, only_events, in_both = set(), set(), set(), set()
    else:
        json_union, only_json, only_events, in_both = check_v3_coverage(
            report, day_snapshots, days_sorted, events_data["event_entity_ids"]
        )
        check_v4_silent(report, day_snapshots, days_sorted, only_json,
                        events_data["event_entity_ids"],
                        events_data["entity_event_types"],
                        events_data["registry_updates"])
        check_v5_filtered(report, only_events)
        check_v6_ru_schema(report, events_data["registry_updates"])
        check_v7_cross_check(report, day_snapshots, days_sorted, ru_by_day)

    check_v8_csv(report, days_info)
    device_changes, devices_added, devices_removed = check_d1_d2_device(
        report, day_snapshots, days_sorted
    )
    hidden_changes = check_h1_hidden_variation(report, day_snapshots, days_sorted)

    if not args.skip_events:
        check_h2_hidden_events(report, day_snapshots, days_sorted, events_data)
    else:
        report.heading("H2 — HIDDEN × EVENTS (SKIPPED)")

    # ---- Write outputs ----
    with open(args.out_txt, "w", encoding="utf-8") as f:
        f.write(report.text())

    summary = {
        "corpus": str(root),
        "days": len(days_sorted),
        "mode": "skip_events" if args.skip_events else "full",
        "json_eid_union": len(json_union),
        "event_union": len(events_data["event_entity_ids"]),
        "in_both": len(in_both),
        "only_json": len(only_json),
        "only_events": len(only_events),
        "renamed_uids": len(renamed_uids),
        "reused_eids": len(reused_eids),
        "registry_update_events_total": len(events_data["registry_updates"]),
        "device_field_changes": {f: len(c) for f, c in device_changes.items()},
        "devices_added": len(devices_added),
        "devices_removed": len(devices_removed),
        "hidden_changes": len(hidden_changes),
    }
    with open(args.out_json, "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2)

    print(f"\nReport: {args.out_txt}", file=sys.stderr)
    print(f"JSON:   {args.out_json}", file=sys.stderr)


if __name__ == "__main__":
    main()