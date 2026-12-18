#!/usr/bin/env python3
"""
build_registry.py — Build the versioned registry tables from daily JSON
snapshots + event-inferred entities.

Tables written:
    registry_areas       (18 rows, no versioning — stable)
    registry_devices     (186 devices, versioned — sw_version/manufacturer/model change)
    registry_entities    (3133 from JSON, 286 inferred from events, versioned)

Versioning logic:
  - Areas: single insert, no time dimension.
  - Devices/entities: walk all 34 days; on any tracked-field change (or
    disappearance / reappearance), close the current version and start a new
    one. Preserves the "what was entity X's config at time T" query.
  - Entities that emit events but never appear in JSON: one version with
    source='inferred_from_events'.
  - Entities that emit events BEFORE their first JSON appearance: prepend an
    'inferred_from_events' version.

Idempotent: TRUNCATEs the three registry_* tables before inserting.
Read-only on events.

Usage:
    python3 build_registry.py $DATA_DIR
    python3 build_registry.py $DATA_DIR --dsn "postgresql://user:pw@host:port/db"
"""

import argparse
import json
import os
import sys
from collections import defaultdict
from pathlib import Path
from datetime import datetime

import psycopg
from psycopg.types.json import Jsonb


# ---------- JSON snapshot loader ----------

def load_snapshots(root):
    """Return list of dicts: {day, generated_at, areas, entities, devices}."""
    snapshots = []
    for folder in sorted(root.iterdir()):
        if not folder.is_dir():
            continue
        jf = list(folder.glob("devices-*.json"))
        if not jf:
            continue
        with jf[0].open("r", encoding="utf-8") as f:
            snap = json.load(f)

        area_name_to_id = {a["name"]: a["area_id"]
                           for a in snap.get("areas", [])
                           if a.get("area_id") and a.get("name")}
        areas = {a["area_id"]: a["name"]
                 for a in snap.get("areas", [])
                 if a.get("area_id")}

        entities = {}
        devices = {}
        for dev in snap.get("devices", []):
            did = dev.get("device_id")
            if not did:
                continue
            dev_area_name = dev.get("area")
            dev_area_id = area_name_to_id.get(dev_area_name)
            devices[did] = {
                "device_id": did,
                "name": dev.get("name"),
                "protocol": dev.get("protocol"),
                "manufacturer": dev.get("manufacturer"),
                "model": dev.get("model"),
                "model_id": dev.get("model_id"),
                "sw_version": dev.get("sw_version"),
                "area_id": dev_area_id,
                "via_device_id": dev.get("via_device_id"),
                "disabled": dev.get("disabled"),
                "identifiers": sorted(
                    (tuple(i) if isinstance(i, list) else str(i))
                    for i in (dev.get("identifiers") or [])
                ),
            }
            for ent in dev.get("entities", []):
                eid = ent.get("entity_id")
                if not eid:
                    continue
                own_area_name = ent.get("area")
                own_area_id = area_name_to_id.get(own_area_name)
                entities[eid] = {
                    "entity_id": eid,
                    "device_id": did,
                    "domain": ent.get("domain"),
                    "name": ent.get("name"),
                    "platform": ent.get("platform"),
                    "device_class": ent.get("device_class"),
                    "unit": ent.get("unit"),
                    "state_class": ent.get("state_class"),
                    "entity_category": ent.get("entity_category"),
                    "area_id": own_area_id or dev_area_id,
                    "disabled": ent.get("disabled"),
                    "hidden": ent.get("hidden"),
                }

        # Parse generated_at to a datetime so downstream comparisons work
        generated_at_raw = snap.get("generated_at")
        generated_at = None
        if generated_at_raw:
            try:
                generated_at = datetime.fromisoformat(
                    generated_at_raw.replace("Z", "+00:00")
                )
            except (ValueError, AttributeError):
                print(f"[!] {jf[0]}: unparseable generated_at={generated_at_raw!r}",
                      file=sys.stderr)

        snapshots.append({
            "day": folder.name,
            "generated_at": generated_at,
            "areas": areas,
            "entities": entities,
            "devices": devices,
        })
    return snapshots


# ---------- versioning ----------

def diff_fields(prev, curr, fields):
    return {f: (prev.get(f), curr.get(f)) for f in fields if prev.get(f) != curr.get(f)}


def build_versions_full(all_days, day_records_by_day, fields):
    """
    all_days: list of (day_str, generated_at)
    day_records_by_day: {day_str: record_dict} — only days where the entity existed
    Returns: list of version dicts with valid_from / valid_to filled.
    """
    versions = []
    current = None
    for day, gen_at in all_days:
        rec = day_records_by_day.get(day)
        if rec is None:
            # Entity absent this day
            if current is not None:
                current["valid_to"] = gen_at
                versions.append(current)
                current = None
        else:
            if current is None:
                current = {**rec, "valid_from": gen_at, "valid_to": None}
            elif diff_fields(current, rec, fields):
                current["valid_to"] = gen_at
                versions.append(current)
                current = {**rec, "valid_from": gen_at, "valid_to": None}
            # else: unchanged, keep current open
    if current is not None:
        versions.append(current)
    return versions

# ---------- NUL sanitization ----------

def sanitize_nul(obj):
    """
    Recursively remove NUL (0x00) bytes from all strings in `obj`.

    PostgreSQL text columns reject NUL bytes (they are stored as C-strings
    internally). JSON allows \u0000 in strings, and Python's json.load turns
    that into an actual \x00 character in the resulting string. Device-reported
    strings (sw_version, model, identifiers) occasionally carry these.

    Returns (cleaned_obj, count_of_NULs_stripped).
    """
    if isinstance(obj, str):
        if "\x00" in obj:
            return obj.replace("\x00", ""), 1
        return obj, 0
    if isinstance(obj, list):
        out = []
        total = 0
        for x in obj:
            c, n = sanitize_nul(x)
            out.append(c)
            total += n
        return out, total
    if isinstance(obj, tuple):
        out, n = sanitize_nul(list(obj))
        return tuple(out), n
    if isinstance(obj, dict):
        out = {}
        total = 0
        for k, v in obj.items():
            c, n = sanitize_nul(v)
            out[k] = c
            total += n
        return out, total
    return obj, 0


# ---------- DB ----------

def open_connection(args):
    dsn = args.dsn or (
        f"postgresql://{os.environ.get('DB_USER', 'iot_agent')}:"
        f"{os.environ.get('DB_PASSWORD', '')}@"
        f"{os.environ.get('DB_HOST', '127.0.0.1')}:"
        f"{os.environ.get('DB_PORT', '5432')}/"
        f"{os.environ.get('DB_NAME', 'iot_memory')}"
    )
    return psycopg.connect(dsn)


def ensure_schema(conn):
    with conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS registry_areas (
                area_id  text PRIMARY KEY,
                name     text NOT NULL
            );
            CREATE TABLE IF NOT EXISTS registry_devices (
                device_id      text NOT NULL,
                valid_from     timestamptz NOT NULL,
                valid_to       timestamptz,
                name           text,
                protocol       text,
                manufacturer   text,
                model          text,
                model_id       text,
                sw_version     text,
                area_id        text,
                via_device_id  text,
                disabled       boolean,
                identifiers    jsonb,
                PRIMARY KEY (device_id, valid_from)
            );
            CREATE TABLE IF NOT EXISTS registry_entities (
                entity_id         text NOT NULL,
                valid_from        timestamptz NOT NULL,
                valid_to          timestamptz,
                device_id         text,
                domain            text NOT NULL,
                name              text,
                platform          text,
                device_class      text,
                unit              text,
                state_class       text,
                entity_category   text,
                area_id           text,
                disabled          boolean,
                hidden            boolean,
                source            text NOT NULL,
                PRIMARY KEY (entity_id, valid_from)
            );
        """)
    conn.commit()


def truncate_registry(conn):
    with conn.cursor() as cur:
        cur.execute("TRUNCATE registry_entities")
        cur.execute("TRUNCATE registry_devices")
        cur.execute("TRUNCATE registry_areas")
    conn.commit()


def insert_areas(conn, areas):
    if not areas:
        return 0
    with conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO registry_areas (area_id, name) VALUES (%s, %s)",
            list(areas.items()),
        )
    conn.commit()
    return len(areas)


def insert_devices(conn, versions):
    if not versions:
        return 0
    cleaned_rows = []
    nul_count = 0
    nul_devices = []
    for v in versions:
        cleaned, n = sanitize_nul(v)
        if n:
            nul_count += n
            nul_devices.append((v["device_id"], n))
        cleaned_rows.append((
            cleaned["device_id"], cleaned["valid_from"], cleaned["valid_to"], # type: ignore
            cleaned.get("name"), cleaned.get("protocol"), cleaned.get("manufacturer"), # type: ignore
            cleaned.get("model"), cleaned.get("model_id"), cleaned.get("sw_version"), # type: ignore
            cleaned.get("area_id"), cleaned.get("via_device_id"), cleaned.get("disabled"), # type: ignore
            Jsonb(cleaned.get("identifiers") or []), # type: ignore
        ))
    with conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO registry_devices
              (device_id, valid_from, valid_to, name, protocol, manufacturer,
               model, model_id, sw_version, area_id, via_device_id, disabled,
               identifiers)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            """,
            cleaned_rows,
        )
    conn.commit()
    if nul_count:
        print(f"  (stripped {nul_count} NUL byte(s) from "
              f"{len(nul_devices)} device field(s))", file=sys.stderr)
        for did, n in nul_devices[:5]:
            print(f"    {did[:16]}...  {n} NUL(s)", file=sys.stderr)
    return len(versions)


def insert_entities(conn, versions):
    if not versions:
        return 0
    cleaned_rows = []
    nul_count = 0
    for v in versions:
        cleaned, n = sanitize_nul(v)
        nul_count += n
        cleaned_rows.append((
            cleaned["entity_id"], cleaned["valid_from"], cleaned["valid_to"], # type: ignore
            cleaned.get("device_id"), cleaned.get("domain"), cleaned.get("name"), # type: ignore
            cleaned.get("platform"), cleaned.get("device_class"), cleaned.get("unit"), # type: ignore
            cleaned.get("state_class"), cleaned.get("entity_category"), # type: ignore
            cleaned.get("area_id"), cleaned.get("disabled"), cleaned.get("hidden"), # type: ignore
            cleaned.get("source", "json"), # type: ignore
        ))
    with conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO registry_entities
              (entity_id, valid_from, valid_to, device_id, domain, name,
               platform, device_class, unit, state_class, entity_category,
               area_id, disabled, hidden, source)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            """,
            cleaned_rows,
        )
    conn.commit()
    if nul_count:
        print(f"  (stripped {nul_count} NUL byte(s) from entity fields)",
              file=sys.stderr)
    return len(versions)


# ---------- events queries ----------

def query_entity_first_ts(conn):
    with conn.cursor() as cur:
        cur.execute("""
            SELECT entity_id, MIN(ts)
            FROM events
            WHERE entity_id IS NOT NULL
            GROUP BY entity_id
        """)
        return {eid: ts for eid, ts in cur.fetchall()}


def query_first_state_changed_attrs(conn, entity_ids):
    if not entity_ids:
        return {}
    with conn.cursor() as cur:
        cur.execute("""
            SELECT DISTINCT ON (entity_id)
                   entity_id, ts,
                   payload->'data'->'new_state'->'attributes'
            FROM events
            WHERE event_type = 'state_changed'
              AND entity_id = ANY(%s)
            ORDER BY entity_id, ts
        """, (list(entity_ids),))
        out = {}
        for eid, ts, attrs in cur.fetchall():
            out[eid] = {"ts": ts, "attrs": attrs or {}}
        return out


# ---------- helpers for inferred entities ----------

def infer_entity_row(eid, attrs, valid_from, valid_to, source="inferred_from_events"):
    domain = eid.split(".")[0] if "." in eid else "unknown"
    return {
        "entity_id": eid,
        "valid_from": valid_from,
        "valid_to": valid_to,
        "device_id": None,
        "domain": domain,
        "name": attrs.get("friendly_name"),
        "platform": None,
        "device_class": attrs.get("device_class"),
        "unit": attrs.get("unit_of_measurement"),
        "state_class": attrs.get("state_class"),
        "entity_category": None,
        "area_id": None,
        "disabled": False,
        "hidden": False,
        "source": source,
    }


# ---------- main ----------

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("corpus_root")
    ap.add_argument("--dsn", default=None)
    args = ap.parse_args()

    root = Path(args.corpus_root).resolve()
    if not root.is_dir():
        print(f"not a directory: {root}", file=sys.stderr)
        sys.exit(1)

    print("Loading JSON snapshots...", file=sys.stderr)
    snapshots = load_snapshots(root)
    if not snapshots:
        print("No snapshots found.", file=sys.stderr)
        sys.exit(1)
    print(f"  {len(snapshots)} snapshots", file=sys.stderr)

    all_days = [(s["day"], s["generated_at"]) for s in snapshots]

    DEVICE_FIELDS = (
        "name", "protocol", "manufacturer", "model", "model_id",
        "sw_version", "area_id", "via_device_id", "disabled", "identifiers",
    )
    ENTITY_FIELDS = (
        "device_id", "domain", "name", "platform", "device_class",
        "unit", "state_class", "entity_category", "area_id",
        "disabled", "hidden",
    )

    # Areas: from the latest snapshot (all 18 are stable)
    areas = snapshots[-1]["areas"]

    # ---- Devices ----
    all_device_ids = set()
    for s in snapshots:
        all_device_ids |= set(s["devices"].keys())

    device_versions = []
    for did in all_device_ids:
        day_recs = {}
        for s in snapshots:
            rec = s["devices"].get(did)
            if rec is not None:
                day_recs[s["day"]] = rec
        vers = build_versions_full(all_days, day_recs, DEVICE_FIELDS)
        for v in vers:
            v["device_id"] = did
        device_versions.extend(vers)

    # ---- Entities (JSON) ----
    all_eids = set()
    for s in snapshots:
        all_eids |= set(s["entities"].keys())

    versions_by_eid = defaultdict(list)
    for eid in all_eids:
        day_recs = {}
        for s in snapshots:
            rec = s["entities"].get(eid)
            if rec is not None:
                day_recs[s["day"]] = rec
        vers = build_versions_full(all_days, day_recs, ENTITY_FIELDS)
        for v in vers:
            v["entity_id"] = eid
            v["source"] = "json"
        versions_by_eid[eid] = vers

    # ---- DB pass ----
    with open_connection(args) as conn:
        ensure_schema(conn)
        truncate_registry(conn)

        n = insert_areas(conn, areas)
        print(f"Areas inserted:           {n}", file=sys.stderr)

        n = insert_devices(conn, device_versions)
        print(f"Device version rows:      {n}", file=sys.stderr)

        # First event ts per entity (used to detect event-only and edge cases)
        first_ts_by_entity = query_entity_first_ts(conn)
        print(f"Entities with events:     {len(first_ts_by_entity)}", file=sys.stderr)

        # Inferred entities: events but never in JSON
        event_only_eids = set(first_ts_by_entity) - all_eids
        inferred_attrs = query_first_state_changed_attrs(conn, list(event_only_eids))

        inferred_versions = []
        for eid in event_only_eids:
            attrs = (inferred_attrs.get(eid) or {}).get("attrs") or {}
            inferred_versions.append(infer_entity_row(
                eid, attrs,
                valid_from=first_ts_by_entity[eid],
                valid_to=None,
            ))

        # Edge case: entity in JSON AND emits events BEFORE its first JSON appearance
        edge_cases = []
        for eid in set(all_eids) & set(first_ts_by_entity):
            first_event_ts = first_ts_by_entity[eid]
            vers = versions_by_eid.get(eid)
            if not vers:
                continue
            first_json_ts = min(v["valid_from"] for v in vers)
            if first_event_ts < first_json_ts:
                edge_cases.append((eid, first_event_ts, first_json_ts))

        if edge_cases:
            edge_attrs = query_first_state_changed_attrs(
                conn, [eid for eid, _, _ in edge_cases]
            )
            for eid, first_event_ts, first_json_ts in edge_cases:
                attrs = (edge_attrs.get(eid) or {}).get("attrs") or {}
                pre_version = infer_entity_row(
                    eid, attrs,
                    valid_from=first_event_ts,
                    valid_to=first_json_ts,
                )
                versions_by_eid[eid].insert(0, pre_version)

        all_entity_versions = []
        for eid, vers in versions_by_eid.items():
            all_entity_versions.extend(vers)
        all_entity_versions.extend(inferred_versions)

        n = insert_entities(conn, all_entity_versions)
        print(f"Entity version rows:      {n}", file=sys.stderr)
        print(f"  (JSON versions:         "
              f"{sum(len(v) for v in versions_by_eid.values())})", file=sys.stderr)
        print(f"  (inferred-only:         {len(inferred_versions)})", file=sys.stderr)
        print(f"  (pre-JSON edge cases:   {len(edge_cases)})", file=sys.stderr)

        # ---- Verification ----
        print("\nVerification:", file=sys.stderr)
        with conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM registry_areas")
            print(f"  registry_areas:            {cur.fetchone()[0]}", file=sys.stderr) # type: ignore

            cur.execute("SELECT count(DISTINCT device_id) FROM registry_devices")
            print(f"  distinct devices:          {cur.fetchone()[0]}", file=sys.stderr) # type: ignore

            cur.execute("SELECT count(*) FROM registry_devices")
            print(f"  device version rows:       {cur.fetchone()[0]}", file=sys.stderr) # type: ignore

            cur.execute("SELECT count(DISTINCT entity_id) FROM registry_entities")
            print(f"  distinct entities:         {cur.fetchone()[0]}", file=sys.stderr) # type: ignore

            cur.execute("SELECT count(*) FROM registry_entities")
            print(f"  entity version rows:       {cur.fetchone()[0]}", file=sys.stderr) # type: ignore

            cur.execute(
                "SELECT source, count(*) FROM registry_entities GROUP BY source"
            )
            print(f"  source breakdown:", file=sys.stderr)
            for src, c in cur.fetchall():
                print(f"    {src:25s} {c}", file=sys.stderr)

            # Spot check: entity that changed
            cur.execute("""
                SELECT entity_id, valid_from, valid_to, name, entity_category
                FROM registry_entities
                WHERE entity_id = 'sensor.chambre_bas_th_temperature'
                ORDER BY valid_from
            """)
            rows = cur.fetchall()
            print(f"  spot-check sensor.chambre_bas_th_temperature: "
                  f"{len(rows)} version(s)", file=sys.stderr)
            for r in rows[:3]:
                print(f"    {r}", file=sys.stderr)

            # Spot check: removed entity
            cur.execute("""
                SELECT entity_id, valid_from, valid_to
                FROM registry_entities
                WHERE entity_id = 'sensor.cuisine_presence_sensor_bh1750_illuminance'
                ORDER BY valid_from
            """)
            rows = cur.fetchall()
            print(f"  spot-check removed entity: {len(rows)} version(s)", file=sys.stderr)
            for r in rows:
                print(f"    {r}", file=sys.stderr)

            # Sample inferred entities
            cur.execute("""
                SELECT entity_id, valid_from, source
                FROM registry_entities
                WHERE source = 'inferred_from_events'
                LIMIT 5
            """)
            print(f"  sample inferred:", file=sys.stderr)
            for r in cur.fetchall():
                print(f"    {r}", file=sys.stderr)

            # Device version counts by device
            cur.execute("""
                SELECT device_id, count(*) FROM registry_devices
                GROUP BY device_id HAVING count(*) > 1
                ORDER BY count(*) DESC LIMIT 5
            """)
            print(f"  devices with multiple versions (top 5):", file=sys.stderr)
            for did, c in cur.fetchall():
                print(f"    {did[:20]}... {c} versions", file=sys.stderr)

    print("\nDone.", file=sys.stderr)


if __name__ == "__main__":
    main()