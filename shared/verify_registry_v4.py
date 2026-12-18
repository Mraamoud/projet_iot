#!/usr/bin/env python3
"""
verify_hidden.py — Does `hidden` interact with events?

Answers:
  - Do hidden entities emit events? how many? which types?
  - Are hidden entities "shadow twins" of visible siblings (same device, same ts)?
"""

import json
import sys
from collections import Counter, defaultdict
from pathlib import Path

def main(root):
    root = Path(root).resolve()
    hidden_entities = {}   # eid -> {device_id, platform, domain, hidden}
    visible_by_device = defaultdict(set)

    # last day's JSON for the hidden flag (constant across days per v3)
    last_json = sorted(root.glob("*/devices-*.json"))[-1]
    snap = json.loads(last_json.read_text(encoding="utf-8"))
    for dev in snap.get("devices", []):
        did = dev.get("device_id")
        for ent in dev.get("entities", []):
            eid = ent.get("entity_id")
            if not eid:
                continue
            rec = {
                "device_id": did,
                "domain": ent.get("domain"),
                "platform": ent.get("platform"),
                "hidden": ent.get("hidden"),
            }
            if ent.get("hidden"):
                hidden_entities[eid] = rec
            else:
                visible_by_device[did].add(eid)

    # stream events: for each event, record entity_id + ts + event_type
    event_types_by_eid = defaultdict(Counter)
    hidden_state_changed_ts = defaultdict(list)
    visible_state_changed_ts = defaultdict(list)

    for f in sorted(root.glob("*/events-*.jsonl")):
        with f.open("r", encoding="utf-8-sig", errors="replace") as fh:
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
                eid = data.get("entity_id")
                eids_here = []
                if isinstance(eid, str) and eid:
                    eids_here.append(eid)
                elif isinstance(eid, list):
                    eids_here.extend(e for e in eid if isinstance(e, str))
                sd = data.get("service_data")
                if isinstance(sd, dict):
                    e2 = sd.get("entity_id")
                    if isinstance(e2, str) and e2:
                        eids_here.append(e2)
                    elif isinstance(e2, list):
                        eids_here.extend(e for e in e2 if isinstance(e, str))

                ts = obj.get("time_fired")
                for e in eids_here:
                    if et:
                        event_types_by_eid[e][et] += 1
                    if et == "state_changed" and ts:
                        if e in hidden_entities:
                            hidden_state_changed_ts[e].append(ts)
                        else:
                            visible_state_changed_ts[e].append(ts)

    # report
    L = []
    def w(s=""):
        L.append(s)

    w(f"Hidden entities: {len(hidden_entities)}")
    w()

    # 1. Do hidden entities emit events?
    emitters = set(hidden_entities) & set(event_types_by_eid)
    w(f"Do hidden entities emit events?")
    w(f"  hidden entities that emit: {len(emitters)}/{len(hidden_entities)}")
    w()

    # 2. Event type breakdown
    hidden_event_types = Counter()
    for eid in emitters:
        hidden_event_types.update(event_types_by_eid[eid])
    w(f"Event types emitted by hidden entities (top 10):")
    for et, c in hidden_event_types.most_common(10):
        w(f"  {str(et):30s} {c}")
    w()

    # 3. Domain breakdown
    dom = Counter(hidden_entities[e]["domain"] for e in hidden_entities if e in emitters)
    w(f"Domains of hidden entities that emit:")
    for d, c in dom.most_common(10):
        w(f"  {d:20s} {c}")
    w()

    # 4. Shadow twin detection: hidden entity emits state_changed, does a visible sibling at same device emit at nearly the same time?
    w(f"Shadow twin detection (hidden entity state_changed — is there a visible sibling at same ts ± 100ms?)")
    twins = 0
    checked = 0
    for eid, ts_list in hidden_state_changed_ts.items():
        did = hidden_entities[eid]["device_id"]
        siblings = visible_by_device.get(did, set())
        if not siblings:
            continue
        checked += 1
        sample_ts = ts_list[:10]
        # check first 10 hidden events against any sibling
        hits = 0
        for ts in sample_ts:
            for sib in siblings:
                sibs = visible_state_changed_ts.get(sib, [])
                if any(abs(_parse_ts(s) - _parse_ts(ts)) < 0.1 for s in sibs):
                    hits += 1
                    break
        if hits >= len(sample_ts) * 0.8:
            twins += 1
    w(f"  hidden entities with ≥1 visible sibling on same device: {checked}")
    w(f"  ...of which ≥80% of state_changed are mirrored within 100ms: {twins}")
    w()

    # 5. Sample 5 hidden entities with their sibling relationships
    w("Sample 5 hidden entities and siblings:")
    for eid in list(hidden_state_changed_ts)[:5]:
        did = hidden_entities[eid]["device_id"]
        sibs = visible_by_device.get(did, set())
        w(f"\n  hidden: {eid} (device={did}, platform={hidden_entities[eid]['platform']})")
        w(f"    emits {sum(event_types_by_eid[eid].values())} events total, "
          f"{len(hidden_state_changed_ts[eid])} state_changed")
        w(f"    visible siblings on same device: {list(sibs)[:5]}")

    print("\n".join(L))


def _parse_ts(s):
    # crude ISO parse: seconds since epoch (for diff calculations)
    from datetime import datetime
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()
    except Exception:
        return 0.0


if __name__ == "__main__":
    main(sys.argv[1])