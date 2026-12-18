#!/usr/bin/env python3
"""
verify_registry_v3.py — Verify device-level variation and `hidden` variation.

Answers:
  D1  Which device fields vary across the 34 daily snapshots?
  D2  Are any devices added or removed day-to-day?
  H1  Does `hidden` ever change on an entity across the window?
"""

import argparse
import json
import sys
from collections import defaultdict
from pathlib import Path


def iter_snapshots(root):
    for folder in sorted(root.iterdir()):
        if not folder.is_dir():
            continue
        jf = list(folder.glob("devices-*.json"))
        if jf:
            yield folder.name, jf[0]


def extract_devices(snap):
    area_map = {a.get("name"): a.get("area_id") for a in snap.get("areas", [])}
    devices = {}
    entities = {}
    for dev in snap.get("devices", []):
        did = dev.get("device_id")
        if not did:
            continue
        dev_area_name = dev.get("area")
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
            "area_id": area_map.get(dev_area_name) if dev_area_name else None,
            "via_device_id": dev.get("via_device_id"),
            "disabled": dev.get("disabled"),
            "entry_type": dev.get("entry_type"),
            "identifiers": tuple(
                tuple(i) if isinstance(i, list) else i
                for i in (dev.get("identifiers") or [])
            ),
            "connections": tuple(
                tuple(c) if isinstance(c, list) else c
                for c in (dev.get("connections") or [])
            ),
        }
        for ent in dev.get("entities", []):
            eid = ent.get("entity_id")
            if eid:
                entities[eid] = {"hidden": ent.get("hidden")}
    return devices, entities


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("root")
    ap.add_argument("--out-txt", default="registry_verification_v3.txt")
    ap.add_argument("--out-json", default="registry_verification_v3.json")
    args = ap.parse_args()

    root = Path(args.root).resolve()
    if not root.is_dir():
        print(f"not a directory: {root}", file=sys.stderr)
        sys.exit(1)

    day_devices = {}
    day_entities = {}
    days = []
    for day, jf in iter_snapshots(root):
        try:
            with jf.open("r", encoding="utf-8") as f:
                snap = json.load(f)
        except Exception as e:
            print(f"[!] {jf}: {e}", file=sys.stderr)
            continue
        dev, ent = extract_devices(snap)
        day_devices[day] = dev
        day_entities[day] = ent
        days.append(day)

    days = sorted(days)
    print(f"Days: {len(days)}", file=sys.stderr)

    # ---- D1 + D2: device field variation, added, removed ----
    device_field_changes = defaultdict(list)
    device_added = []
    device_removed = []

    for i in range(1, len(days)):
        prev = day_devices[days[i - 1]]
        curr = day_devices[days[i]]
        for did in set(curr) - set(prev):
            device_added.append((days[i], did))
        for did in set(prev) - set(curr):
            device_removed.append((days[i], did))
        for did in set(prev) & set(curr):
            p, c = prev[did], curr[did]
            for field in p:
                if field == "device_id":
                    continue
                if p[field] != c[field]:
                    device_field_changes[field].append(
                        (days[i], did, p[field], c[field])
                    )

    # ---- H1: hidden variation ----
    hidden_changes = []
    for i in range(1, len(days)):
        prev = day_entities[days[i - 1]]
        curr = day_entities[days[i]]
        for eid in set(prev) & set(curr):
            if prev[eid]["hidden"] != curr[eid]["hidden"]:
                hidden_changes.append(
                    (days[i], eid, prev[eid]["hidden"], curr[eid]["hidden"])
                )

    # ---- report ----
    L = []
    def w(s=""):
        L.append(s)

    w("=" * 78)
    w("REGISTRY VERIFICATION v3 — device variation + hidden variation")
    w("=" * 78)
    w()
    w("D1 — DEVICE FIELD VARIATION (across all {} snapshots)".format(len(days)))
    w("-" * 78)
    if not device_field_changes:
        w("  No device field changes across the entire window.")
        w("  => Device-level versioning NOT justified for this corpus.")
    else:
        total = sum(len(v) for v in device_field_changes.values())
        w(f"  {len(device_field_changes)} distinct field(s) changed, {total} total change(s)")
        for field, changes in sorted(
            device_field_changes.items(), key=lambda x: -len(x[1])
        ):
            w(f"\n  field: {field}  ({len(changes)} change(s))")
            for day, did, old, new in changes[:5]:
                w(f"    {day}  {did[:20]}...  {old!r} -> {new!r}")
            if len(changes) > 5:
                w(f"    ... and {len(changes) - 5} more")
        w()
        w("  => Device-level versioning IS justified (at least for the field(s) above).")
    w()
    w(f"  Devices added:   {len(device_added)}")
    for day, did in device_added[:10]:
        w(f"    {day}  {did}")
    w(f"  Devices removed: {len(device_removed)}")
    for day, did in device_removed[:10]:
        w(f"    {day}  {did}")
    w()
    w("H1 — `hidden` FIELD VARIATION (across all snapshots)")
    w("-" * 78)
    if not hidden_changes:
        w("  `hidden` never changes — every entity's hidden state is constant.")
        w("  => No time-varying hidden signal; `hidden` can be dropped as a column.")
    else:
        w(f"  {len(hidden_changes)} hidden-change event(s):")
        for day, eid, old, new in hidden_changes[:40]:
            w(f"    {day}  {eid}:  {old} -> {new}")
        if len(hidden_changes) > 40:
            w(f"    ... and {len(hidden_changes) - 40} more")
        w("  => `hidden` DOES vary — keep as versioned column.")
    w()

    txt = "\n".join(L)
    with open(args.out_txt, "w", encoding="utf-8") as f:
        f.write(txt)

    summary = {
        "days": len(days),
        "device_field_changes": {f: len(c) for f, c in device_field_changes.items()},
        "devices_added": len(device_added),
        "devices_removed": len(device_removed),
        "hidden_changes": len(hidden_changes),
    }
    with open(args.out_json, "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2)

    print(f"\nReport: {args.out_txt}", file=sys.stderr)
    print(f"JSON:   {args.out_json}", file=sys.stderr)


if __name__ == "__main__":
    main()