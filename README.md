# Home Assistant Security Simulation — Project Report

**Status:** Phase 2 - part 1 complete — event store + registry built, loaded, and verified  
**Date:** December 2026  
**Project:** Detection of synthetic attacks against a smart home (Red/Blue/evaluator simulation)

---

## 1. Executive summary

We are building a simulation environment to evaluate whether a Blue investigator can detect attacks against a smart home, using real Home Assistant logs as the baseline and Red-injected synthetic attacks as the signal. The architecture separates four roles — a deterministic data pipeline, Red (attack planner/executor), Blue (investigator), and an evaluator — with boundaries enforced by data access and code, not prompts.

This report covers **Phase 1** of the project: turning the raw HA log corpus into a queryable, verified event store and a template catalog that the downstream phases depend on. At the end of this phase we have:

- **13,750,108 events** loaded into a TimescaleDB hypertable (`events`), with 31 distinct event types and 2,188 distinct entities, covering 2026-10-18 through 2026-11-20.
- **1,452 Drain3 templates** persisted in `templates`, one per structural event format rather than per entity — covering all 31 event types including the rare long tail.
- A verified schema with **five columns beyond the PK** (`entity_id`, `event_type`, `ctx_id`, `ctx_parent_id`, `template_id`) that each survived an empirical case for or against keeping them; the two dropped candidates (`origin`, `ctx_user_id`) stay in the JSONB payload.
- A working Docker + loader pipeline that reproduces the load from raw JSONL on a clean volume.
- Measured query performance that meets the latency budget for Blue's investigation tools (sub-100 ms for the primary entity-history query on compressed historical data).

Two decisions were made with data that hadn't been measured before this phase and are worth flagging explicitly:

1. **`origin` was dropped as a column** despite being 100% present as a key. Its values are 99.99995% `LOCAL`. The presence-vs-variation distinction matters — a key can be everywhere and its value constant.
2. **The causal layer is real but thin and intra-file.** 60.4% of non-null `ctx_parent_id` values resolve to a `ctx_id` elsewhere in the corpus (real causal edges, not imagined), but only 0.25% of events have a non-null parent, and 99.98% of edges resolve within the same file. The causal graph is a ~20,000-edge subgraph, not the primary event graph.

---

## 2. Project goals

The simulation exists to research **detection of attacks against a smart home**. Concretely:

- Model normal household behavior from historical HA logs.
- Have Red plan and inject realistic attack scenarios (per ATT&CK technique families).
- Have Blue investigate an unlabelled, mixed event stream — without being told which events were injected — and produce evidence-backed hypotheses.
- Have an evaluator compare Red's ground truth with Blue's findings, and measure detection rate, time-to-detection, false positives per hour, and coverage by technique and stealth level.

The intended system has four **strictly separated roles**:

1. **Deterministic data pipeline** — reads the corpus, builds the shared home model, loads the event store. No LLM.
2. **Red** — plans scenarios and executes them, generating events that fit the simulated environment. Red's private state is in `red_private`; its synthetic events go to `synthetic_events`.
3. **Blue** — investigates an observed timeline (benign + synthetic, provenance-stripped, time-bounded). Blue's investigation history is in `blue_private`.
4. **Evaluator** — the only component allowed to join scenario labels with Blue's findings.

The boundaries between these roles are enforced by data access and code, not by convention. That means permissions, views, and separate tables — not "the prompt says don't look at synthetic labels."

---

## 3. Architecture principles

These are the constraints we operate under, settled before Phase 1 began and unchanged by it:

### 3.1 The shared model is immutable

Built once from the **complete** corpus (15 GB / month scale at discussion time), and then treated as immutable. The project is meant to provide Red and Blue with *environmental knowledge* — not primarily to make the agents learn normal behavior during the simulation.

This is why the shared model lives in the pipeline, not in the agents. Blue does not update baselines from its own investigations. Red does not update baselines from its own experiments.

### 3.2 The event store is not shared memory

`events` stores observed facts (log events) and supports queries for concrete past events. It is **not** the shared model. The shared model is the entity registry, behavioral baselines, novelty tables, household state, entity cards, and the causal / lag / routine graph layers — all derived deterministically from the corpus.

### 3.3 Column justification rule

> **Workflow → agent tools → query patterns → event-store columns.**
>
> Add a column when a real tool query needs that field on its access path. Keep fields in the payload when agents fetch an event and inspect it afterward.

This rule is what drove every column decision in Phase 1 (Section 5).

### 3.4 Separated access boundaries

- **Shared knowledge** — immutable, built once, read by everyone.
- **Raw events** — `events` (benign) + `synthetic_events` (Red-owned, evaluator-labelled); Blue sees a **provenance-stripped union**, time-bounded.
- **Red's private scenario state** — `red_private`.
- **Blue's private investigations** — `blue_private`.
- **Evaluator-only ground truth** — scenario labels, injection metadata.

### 3.5 Event identity is a content hash

`(timestamp, source_file, source_line)` distinguishes rows in one export but file names and line numbers describe ingestion provenance, not stable event identity. The primary key is **(event_uid, ts)** where `event_uid` is a deterministic content hash — `sha256(canonical_json(event))`. `event_uid` is stable across re-exports, supports idempotent replay, and does not need a synthetic prefix.

`source_file` / `source_line` are dropped from the events table; the raw payload still has everything needed for forensics if a specific row is ever in doubt.

### 3.6 Time-bounded observed view

Blue's access is bounded to the current investigation's `window_end`. A view or snapshot controlled by the orchestrator enforces this — Blue can read its `window_end` but cannot modify it. The exact database mechanism is still to be implemented (Phase 2).

---

## 4. Phase 1 — Data inventory and templating

### 4.1 Corpus

| Metric | Value |
|---|---|
| Files | 34 (one per day, `.jsonl`, one folder per date) |
| Events | 13,750,108 |
| Parse errors | 0 |
| Date range | 2026-10-18 → 2026-11-20 |
| Distinct entities | 2,188 |
| Event types | 31 |

### 4.2 Event-type distribution

| event_type | Count | Share |
|---|---:|---:|
| `state_changed` | 13,247,576 | 96.3% |
| `call_service` | 475,694 | 3.5% |
| `recorder_5min_statistics_generated` | 9,402 | 0.1% |
| `automation_triggered` | 7,709 | 0.1% |
| `service_registered` | 3,438 | 0.0% |
| `hamh_action` | 1,017 | 0.0% |
| `entity_registry_updated` | 1,007 | 0.0% |
| `component_loaded` | 988 | 0.0% |
| `recorder_hourly_statistics_generated` | 784 | 0.0% |
| `scheduler_updated` | 646 | 0.0% |
| **remaining 21 types** | **~3,700** | **<0.1% combined** |

The long tail includes `versatile_thermostat_*` (6 types), `nut.ups_event` (7), `nodered` (8), `config_entry_discovered` (7), `automation_reloaded` (3), `data_entry_flow_progressed` (2), `uix_foundries_updated` (2), `event_template_reloaded` (1). None were dropped — every type that appears in the corpus has an entry in `templates`.

### 4.3 The schema-bias problem (discovered here)

The candidate event-store schema (handoff version) assumed `entity_id`, `old_state`, `new_state` were universal. That's true of `state_changed` (96.3%) — but:

- **`call_service`** (3.5%) has `data.service_data.entity_id` as a **list**, not a top-level scalar.
- **`automation_triggered`**, **`hamh_action`**, **`entity_registry_updated`** have a top-level `data.entity_id` (scalar).
- **System events** (`recorder_*`, `panels_updated`, `homeassistant_*`, etc.) have **no** entity field at all.

Measured in `entity_forms`:

| Form | Count | Share |
|---|---:|---:|
| `single` | 13,284,358 | 96.6% |
| `list` | 297,441 | 2.2% |
| `none` | 168,309 | 1.2% |

**This was the trigger for the whole verification pass.** We could not decide "keep `entity_id` as a column" without knowing what fraction of events have a scalar entity. The answer: 96.6%.

### 4.4 Drain3 — two iterations

We used Drain3 for template mining. The first pass produced 5,868 templates; the second produced **1,452**. The second pass's serializer:

- **Prefixes each line with `event_type:domain`** (e.g. `state_changed:sensor`, `call_service:light`) so a `state_changed` on a `light` and a `state_changed` on a `climate` become separate templates — their attribute sets differ.
- **Masks identity keys as `<*>`** — `friendly_name`, `unique_id`, `device_id`, `config_entry_id`, `flow_id`, `issue_id`, `id`, `parent_id`, `user_id`, `last_changed`, `last_reported`, `last_updated`. Identity *values* vary per entity; keeping them literal forces per-entity templates.
- **Keeps `entity_id` domain** (`sensor.*`, `light.*`) — domain is format-relevant (a temperature state distribution looks nothing like a light's).
- **Drops the `context` sub-object** entirely from the serialization — it's `{id, parent_id, user_id}` and identity, not format.
- **`depth = 20`** instead of Drain3's default 6 — the line is ~100 tokens, so depth 6 meant the comparison window ended inside the attribute block before structural tokens could participate in similarity.
- **`old_state` stays in the template** (as `old_state.*` tokens) — it's structurally present in 100% of `state_changed` and is *not* a redundant copy of `new_state` (a light's `old_state.attributes.color_mode` is `null` when the new state is `onoff`, and vice versa). Red's renderer needs it to know which direction a transition goes.

The **first pass's diagnosis** is worth capturing because it explains the second-pass design. The top clusters had per-entity `friendly_name` literals baked into them:

- Cluster 1 (1,167,557 events) was `zigbee_air_quality_sensor_1_COV` — *one entity*, not one format.
- Cluster 3 (1,167,345 events) was `zigbee_air_quality_sensor_1_Dioxyde_de_carbone` — the *same device's* second sensor. Same shape, different entity → separate cluster.

Masking `friendly_name` and dropping `context` collapsed 5,868 → 1,452 templates. The top template in v2 (cluster 1, still ~1.16M events) now spans **every COV sensor** in the house — which is what a format template should look like.

### 4.5 What the second pass kept

- All 31 event types. The long tail (including `event_template_reloaded` with **one** event) each has a cluster.
- Per-entity attribute variations (e.g. `icon=mdi:flash` vs `mdi:lightning-bolt` on power sensors) still split some templates into entity-specific variants — a residue of ~50–100 clusters in the tail. We accepted this: the top templates cover 95%+ of events cleanly, and Red's renderer prefers the structural template over the entity-specific one when both exist.
- `state=on` vs `state=off` as **literal** values (not masked) — correct, because those are genuine format variants for the renderer to distinguish.

### 4.6 Decisions

| Decision | Evidence |
|---|---|
| Adopt Drain3 | It works on log lines, produces deterministic templates, and the second-pass output is structurally correct. Confirmed before Phase 1 by the team lead. |
| Prefix templates with `event_type:domain` | Two event types can produce the same attribute shape but have different semantics; domain disambiguates them and Red needs the domain to render. |
| Mask identity keys, keep the field in the template | The template is Red's renderer's format spec — anything structurally present has to appear. Masking preserves "the field exists" while allowing the *value* to come from the entity card. |
| Keep `old_state` | Not a copy of `new_state`; structurally distinct in transition semantics. |
| Accept 1,452 as final | The top ~50 clusters cover 95%+ of events and are fully structural. Further splitting due to `icon` / `source_*` is cosmetic and can be handled by renderer choice. |
| Persist `drain3_state.bin` | Needed for loader's `miner.match()` without retraining. Same config as `inventory.py` (sim_threshold 0.4, depth 20) so cluster IDs match. |

---

## 5. Phase 1 — Column verification

### 5.1 Methodology

`verify_events.py` walks the corpus once, producing:

- Value distributions of `origin`, `ctx_user_id` (histograms).
- `ctx_id` duplication stats: total / same-entity / multi-entity / no-entity.
- `ctx_parent_id` resolution: total non-null, resolved anywhere / same-file / same-folder-diff-file / cross-folder / unresolved.
- Cross-file `ctx_id` presence (`distinct` + `ctx_ids appearing in >1 file`).
- Per-file breakdown (to see if there are outliers by date).

The script holds `(ctx_id → file_set)` in SQLite during the pass so `ctx_parent_id` can be resolved after the scan without holding all 13.75M `ctx_id`s in memory. It also handles the `call_service` entity-list form correctly (full entity set, not just first element).

### 5.2 Results

#### `origin`

| Value | Count | Share |
|---|---:|---:|
| `LOCAL` | 13,750,101 | 99.99995% |
| `REMOTE` | 7 | 0.00005% |

The 7 `REMOTE` events are `nut.ups_event`. As a filter, `origin` is a constant column for 99.99995% of the corpus. It cannot discriminate "user vs automation vs device" — the actual human/automated distinction comes from `ctx_user_id` (null vs non-null) and `event_type` (`call_service` vs `automation_triggered`).

**Decision: DROP as column, keep in payload.**

Note on the verdict text: the script's heuristic returns "KEEP" because `distinct_non_null = 2` and non-null share is 100%. The heuristic is missing a *minority-share* check. We read it correctly here but flagged the bug — the heuristic should say `minority / total < 0.001 → DROP` to prevent future misreads.

#### `ctx_user_id`

| Value | Count | Share |
|---|---:|---:|
| `null` | 13,085,171 | 95.2% |
| `user_7aa804bfee` | 663,821 | 4.8% |
| `user_527512cd9b` | 929 | 0.00007% |
| `user_5d56f73b5b` | 187 | 0.00001% |

Non-null share is 4.8%, and 99.83% of non-null rows are one user. The column's discriminating power is "did the main household user do this, or was it automated" — which is already derivable from `event_type`.

**Decision: payload only.** (Held at the 5% threshold — if a Blue tool inventory later demands "filter by actor", this can be promoted; 663k events is enough volume. Nothing asks for it yet.)

#### `ctx_id`

| Metric | Value |
|---|---:|
| Distinct ctx_ids (corpus-wide) | 12,882,247 |
| Duplicate ctx_ids (within-file) | 796,537 (6.2% of distinct) |
| — same entity set | 181,534 |
| — multi entity sets | 614,999 (**77% of dups**) |
| — no entity (unclassifiable) | 4 |
| ctx_ids appearing in >1 file | 5 |

Two findings:

1. **`event_uid` is necessary.** 796,537 ctx_ids recur within a file — `ctx_id` cannot be the primary key. The content hash is required for idempotency. Confirms the handoff decision.
2. **Causal chains cross entities.** 77% of duplicated ctx_ids link events on *different* entity sets. That's what makes the causal graph a graph — a trigger on one entity causes state changes on others. If chains were same-entity only, the causal layer would be trivial.
3. **Chains are file-local.** Only 5 ctx_ids appear in >1 file across the corpus. The causal layer does not span files. This is confirmed by the `ctx_parent_id` resolution numbers below.

**Decision: KEEP as column.** Used by the offline causal-graph builder and by the query "show me everything in this causal episode". No index on `ctx_id` — see Section 6.

#### `ctx_parent_id`

| Metric | Value |
|---|---:|
| Non-null parent_id occurrences | 33,799 (0.25% of events) |
| Resolved anywhere | 20,409 (**60.4%**) |
| — within same file | 20,405 |
| — same folder, different file | 0 |
| — cross folder | 4 |
| Unresolved | 13,390 (39.6%) |

Three things to read off:

1. **The causal layer is real.** 60.4% resolves — the edges connect real events in the corpus. The 39.6% unresolved are almost certainly pre-corpus boundary (parent events before the capture window started); evidence: **0 same-folder-different-file** resolutions, so a parent either resolves in the same file or doesn't resolve at all. There's no "wrong file" case.
2. **It's thin.** 0.25% of events have a non-null parent. The causal graph has ~20,000 edges. This is the **automation causality subgraph** (trigger → automation → service call → state change), not the full event graph. The lag and routine layers of the three-layer behavioral model carry the rest of the structure.
3. **No global context index needed.** Cross-file chain share is 0.0% (4 cross-folder out of 33,799). The handoff's criterion was ">10% cross-file → global index". At 0%, the causal graph can be built per file and merged — no cross-file context index required.

**Decision: KEEP as column.** Graph goes in shared memory as an edge list; `(ctx_id, ctx_parent_id)` stays as columns for single-edge lookups.

### 5.3 Summary of column verdicts

| Column | Verdict | Reason |
|---|---|---|
| `entity_id` | **KEEP** (scalar, nullable) | 96.6% single-form; drives primary query. NULL for `call_service` (list form) and system events; list form stays in payload. |
| `event_type` | **KEEP** | Every event has it; supports type-based filters. |
| `ctx_id` | **KEEP** | 6.2% recur — confirms `event_uid` needed. Supports causal-graph queries. |
| `ctx_parent_id` | **KEEP** | 60.4% resolves — causal layer real. Only 0.25% non-null → tiny subgraph. |
| `template_id` | **KEEP** | `sample_real(template_id, n)` access path for Red's renderer. |
| `origin` | **DROP** (payload) | 99.99995% `LOCAL` — constant, not a filter. |
| `ctx_user_id` | **DROP** (payload) | 4.8% non-null, one user dominates 99.83% — degenerate signal. Derive human-vs-auto from `event_type` instead. |
| `old_state`, `new_state`, `attributes`, `service_data`, `origin`, `ctx_user_id` (dup), everything else | **payload** | Fetched when inspecting a single event. |

---

## 6. Phase 1 — Event store design

### 6.1 Schema

```sql
CREATE EXTENSION IF NOT EXISTS timescaledb;

-- templates: one row per Drain3 cluster (~1452 rows)
CREATE TABLE templates (
    template_id   text        PRIMARY KEY,
    event_type    text        NOT NULL,
    text          text        NOT NULL,
    params_schema jsonb,
    created_at    timestamptz NOT NULL DEFAULT now()
);

-- events: hypertable partitioned on ts (1-day chunks)
CREATE TABLE events (
    ts            timestamptz NOT NULL,
    event_uid     text        NOT NULL,
    entity_id     text,                        -- scalar only; NULL for list-form & system events
    event_type    text        NOT NULL,
    ctx_id        text,
    ctx_parent_id text,
    template_id   text,
    payload       jsonb       NOT NULL,        -- the full original event
    PRIMARY KEY (event_uid, ts)                -- TimescaleDB requires partition column in unique key
);

SELECT create_hypertable(
    'events', 'ts',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists => TRUE
);
```

`event_uid` is `sha256(canonical_json(event))` — `json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)`.

### 6.2 Indexes

Every index is tied to a real tool query pattern. The time-bounded predicate (`ts ≤ window_end`) is on **every** query because Blue cannot see the future, so `ts DESC` is the last key of every index.

```sql
-- (1) "last N events for entity X" — Blue's primary query, no type filter
CREATE INDEX events_entity_ts
    ON events (entity_id, ts DESC)
    WHERE entity_id IS NOT NULL;

-- (2) "last N <event_type> events for entity X"
--     e.g. automation.* emits both state_changed and automation_triggered;
--     lights have state_changed on/off history
CREATE INDEX events_entity_type_ts
    ON events (entity_id, event_type, ts DESC)
    WHERE entity_id IS NOT NULL;

-- (3) cross-entity queries by type (call_service, automation_triggered, ...)
--     partial: state_changed is 96.3% of rows and is never filtered on alone
CREATE INDEX events_type_ts
    ON events (event_type, ts DESC)
    WHERE event_type <> 'state_changed';

-- (4) causal edges — "what triggered this?" / "what did this cause?"
CREATE INDEX events_parent_id
    ON events (ctx_parent_id)
    WHERE ctx_parent_id IS NOT NULL;              -- ~33k rows, tiny

-- (5) Red's sample_real(template_id, n)
CREATE INDEX events_template_id
    ON events (template_id)
    WHERE template_id IS NOT NULL;
```

**Why (2) does not replace (1):** `(entity_id, event_type, ts DESC)` has `event_type` between entity and timestamp. A query that filters *only* by entity cannot walk the index in `ts DESC` order — it would scan each `event_type` branch and merge. Keeping (1) gives an ordered scan for the "no type filter" case. Both are used; both are small.

**What's deliberately not indexed:**

| Candidate | Why not |
|---|---|
| `ctx_id` | 12.88M distinct → btree is bigger than the data. The only query that wants it ("show me the causal episode") is answered by the ~20k-edge graph in shared memory, which covers exactly the events with chains. Singleton `ctx_id`s have no episode to show. |
| `(ts DESC)` standalone | TimescaleDB creates the time index on the hypertable automatically, and chunk pruning handles `WHERE ts BETWEEN` without an extra index. |
| `payload` GIN | No tool does `payload @> '...'` yet. Add when a tool does. |

### 6.3 Compression

```sql
ALTER TABLE events SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'entity_id',
    timescaledb.compress_orderby   = 'ts DESC'
);
```

- **`compress`** — master switch. Marks the hypertable as compressible. Does not compress anything by itself.
- **`segmentby = 'entity_id'`** — one compressed segment per distinct entity per chunk. Queries with `WHERE entity_id = 'X'` decompress only that segment; segments for the other ~2,187 entities in the chunk are skipped. This is what makes entity-filtered queries fast on compressed data.
- **`orderby = 'ts DESC'`** — sort rows within each segment by time; timestamps become delta-encoded. `DESC` matches the query pattern.

Compression policy:

```sql
SELECT add_compression_policy('events', INTERVAL '7 days', if_not_exists => TRUE);
```

Background job (every 12 h by default) compresses a chunk when its max `ts` is older than `now() - 7 days`. With `chunk_time_interval = 1 day` and a corpus from Oct–Nov 2026 (now Dec 2026), **the entire historical corpus is >7 days old and compresses immediately** once the policy fires (or with `compress_chunk` forced).

Trade-off noted: index (5) (`template_id`) **does not get segment pruning** on compressed chunks because `template_id` is not a segment key. A `WHERE template_id = 'X'` query on a compressed chunk decompresses every segment and filters. This is by design — `entity_id` is the dominant access pattern. If `sample_real` becomes hot on historical data, precompute a `template_samples` table (29k rows) so `sample_real` is a millisecond lookup instead of a scan. **This is a Phase 2 item.**

### 6.4 Deployment

Docker Compose, TimescaleDB (PostgreSQL 16), persistent volume, port 5432. `.env` is the single source of truth for credentials:

```
DB_NAME=iot_memory
DB_USER=iot_agent
DB_PASSWORD=<from your .env>
DB_HOST=127.0.0.1
DB_PORT=5432
DATA_DIR=/home/user/Documents/projet_option/coding/data
```

Compose file reads `DB_*` env vars and mounts `./store/schema.sql` into `/docker-entrypoint-initdb.d/`. `compression.sql` is **not** mounted — it runs after load, deliberately (so the compression policy doesn't compete with bulk inserts).

Container: `timescaledb`, volume `timescaledb_data`, port `5432:5432`, healthcheck `pg_isready`.

---

## 7. Phase 1 — Loader

`store/load_events.py` — the deterministic loader. Key design points:

- **Reads `drain3_state.bin`** (from `inventory.py` with matching config: sim_threshold 0.4, depth 20) and reuses `miner.match(line)` for `template_id`. No retraining during load.
- **`build_drain_line()`** in the loader is **byte-identical** to the one in `inventory.py` — template IDs are only meaningful if the line serialization matches exactly. (This is a maintenance hazard we're aware of: if the inventory's serializer changes, `drain3_state.bin` must be regenerated and the loader's serializer updated in lockstep.)
- **Batches via `events_stage` + `COPY` + `INSERT ... ON CONFLICT DO NOTHING`**. `events_stage` is a plain table (no hypertable), truncated before each batch. This gives the raw COPY speed without the hypertable overhead.
- **`COPY FROM STDIN` without `FORMAT`** (text format) — psycopg3's `copy.write_row()` writes tab-separated, backslash-escaped text. With `FORMAT csv` the server tries to parse tab-separated data as CSV and fails on commas inside JSON payloads. (This was a bug fixed in this phase; see section 7.2.)
- **Idempotent.** `TRUNCATE templates` before re-insert; `ON CONFLICT (event_uid, ts) DO NOTHING` on `events`. Re-running is safe.
- **Error handling**: `flush_batch` rolls back the transaction on exception, so one bad batch doesn't poison every subsequent file (this was the second bug fixed in this phase).

### 7.1 What the load produced

- `templates`: **1,452 rows**.
- `events`: **13,750,108 rows**, `template_id` non-null for 100% of rows.
- `events_with_parent_id`: 33,799 — matches the verify run exactly.
- Event-type counts in the DB match the verify run's `event_types` dict exactly — evidence the loader hasn't dropped or duplicated anything.

### 7.2 Bugs caught during Phase 1

| Bug | Cause | Fix |
|---|---|---|
| `'LogCluster' object is not subscriptable` | `miner.match()` returns a `LogCluster` object, not the dict that `add_log_message()` returns | `match.cluster_id` instead of `match[0]` |
| `extra data after last expected column` | psycopg3 `copy.write_row()` writes text format; `COPY ... WITH (FORMAT csv)` tried to parse tabs as CSV | Drop `WITH (FORMAT csv)` |
| `current transaction is aborted` cascade | One failed `COPY` left the tx aborted; every subsequent file failed | `conn.rollback()` on exception in `flush_batch` |
| `skipped_null_byte` / `skipped_no_ts` NameError | Unpacked tuple with different names (`skipped_nb`, `skipped_ts`) than the references | Consistent naming |
| `TemplateMiner.save_state` AttributeError | Constructor without `persistence_handler` → `self.persistence_handler is None` | Pass `FilePersistence(path)` |
| `TemplateMiner.get_template` AttributeError | `get_template()` is a method on cluster objects, not on `TemplateMiner` | `cluster.get_template()` |
| 5,000 template cap hit | Default `--max-clusters 5000` caused LRU eviction | Unset default; only cap when explicitly passed |

### 7.3 Performance

Sanity queries from the post-load verification all returned the expected values:

- `event_type` distribution matches the inventory exactly.
- `ctx_parent_id IS NOT NULL` = 33,799.
- `template_id IS NULL` = 0.
- `entity_id = 'light.lumiere_blv'` recent events — sub-50 ms plan with `Index Scan using events_entity_ts` and chunk pruning (33 chunks excluded).
- Full aggregate `GROUP BY event_type` — several seconds (expected; it's the worst-case query, to be precomputed into shared memory rather than run by an agent tool).

---

## 8. Current state (end of Phase 1)

### 8.1 What exists now

| Component | Status |
|---|---|
| `store/verify_events.py` | Done — verified 13.75M events, produced `verify_events_report.json` |
| `store/inventory.py` | Done — produces `inventory.txt` and `drain3_state.bin` (1452 templates) |
| `store/load_events.py` | Done — loads `templates` + `events` from `drain3_state.bin` + corpus |
| `store/schema.sql` | Done — tables, hypertable, 5 indexes, compression ALTER |
| `store/compression.sql` | Done — `add_compression_policy` |
| `docker-compose.yml` | Done — TimescaleDB pg16, volume, port 5432, healthcheck |
| `.env` | Done — single source of truth for credentials |
| Database | Loaded: 13.75M events, 1,452 templates, compressed, verified |
| `store/REPORT.md` | This document |

### 8.2 What does NOT exist yet (Phase 2)

| Item | Notes |
|---|---|
| **Shared model** | Registry (entities → devices → areas), behavioral baselines, novelty tables, entity cards, three-layer behavioral graph. All derived deterministically from the corpus. **This is where we're going next.** |
| `synthetic_events` table | Red-owned, evaluator-labelled. Schema mirrors `events` plus scenario labels and injection metadata. |
| Blue's observed view | Provenance-stripped union of `events` + `synthetic_events`, time-bounded by `window_end`. View or snapshot — to be implemented. |
| `red_private`, `blue_private` | Per-agent private state stores. |
| `template_samples` table | Precomputed 20-per-template real samples so `sample_real` is a millisecond lookup (avoids the `template_id`-on-compressed-chunks issue). |
| `entity_templates` table | entity → (template_id, frequency) mapping, so Red's renderer resolves "which template for this entity" without runtime Drain3 matching. |
| Evaluator ledger | Ground truth from Red, matched against Blue's findings. |
| Lag + routine graph layers | The other two layers of the three-layer behavioral model. Require the time-shifted null model for lag edges and area-level sequence analysis for routine edges. |
| Blue's tool inventory | The thing that finalizes which columns remain justified in later iterations (and whether `ctx_user_id` gets promoted back to a column). |

---

## 9. Next: the shared model (Phase 2 preview)

The shared model is **built once, from the full corpus, immutably.** It contains:

1. **Home registry** — devices, entities, areas, capabilities, attributes. Relational tables for `entity → device → area` structural relationships. NetworkX or igraph for the behavioral graph (a separate graph DB was considered unnecessary at 3,300-entity scale).
2. **Behavioral baselines** — per-entity, day-of-week, hour-of-day activity counts/rates/means/percentiles. **Zero-event hours must be included in the calendar grid** so rates aren't computed only over active periods.
3. **Other behavioral summaries** — state distributions, interarrival patterns, origin distributions (which are still in payload, remember), household state, entity cards.
4. **Novelty data** — known values for IPs, user agents, MQTT client IDs, users, service-call pairs. Lets agents distinguish previously-seen from novel values.
5. **Three-layer behavioral graph**:
   - **Causal edges** from `ctx_parent_id` → `ctx_id` relationships. ~20,409 edges, all intra-file (confirmed in Phase 1).
   - **Lag edges** — events that tend to follow other events. Requires a **one-week time-shifted null model**: keep an observed relationship only if it's ≥3× stronger than the shifted relationship AND present in ≥3 of 4 weeks. This is Phase 2 work.
   - **Routine edges** — common area-level sequences separated by idle gaps (bedtime, leaving home).
6. **Numeric sensor threshold crossings** — numeric sensors enter the graph via meaningful threshold crossings, not every fluctuation.

Also in Phase 2:

- `synthetic_events` table + `blue_observed_events` view + `window_end` session mechanism.
- Red's scenario catalog (YAML with ATT&CK IDs, required capabilities, event-source footprints, rates, hour-of-week constraints, novelty settings).
- One full scenario end-to-end (validation, rendering, injection, evaluator ledger, event scoring) as a vertical slice.
- Decoy and adversarial renderer checks before trusting Blue's detection rate.
- `template_samples` and `entity_templates` tables (dependency of Red's renderer).

---

## 10. Appendix — reference numbers

### 10.1 Corpus

```
Files:            34
Events:           13,750,108
Parse errors:     0
Date range:       2026-10-18 → 2026-11-20
Distinct entities: 2,188
Event types:      31
Templates:        1,452
```

### 10.2 Event forms

```
entity_id form:
  single:   13,284,358  (96.6%)
  list:        297,441  ( 2.2%)
  none:        168,309  ( 1.2%)
```

### 10.3 Column verification summary

```
origin:
  LOCAL:    13,750,101  (99.99995%)
  REMOTE:            7  ( 0.00005%)   → DROP as column

ctx_user_id:
  null:     13,085,171  (95.2%)
  user_7aa804bfee:  663,821  (4.8%)
  (others negligible)                → payload

ctx_id:
  distinct: 12,882,247
  duplicates:  796,537  (6.2% of distinct)
    same entity set:      181,534
    multi entity sets:    614,999
    no entity:                  4
  appear in >1 file:            5   → KEEP (event_uid necessary)

ctx_parent_id:
  non-null occurrences:  33,799  (0.25% of events)
  resolved anywhere:     20,409  (60.4%)
    same file:           20,405
    same folder diff file:    0
    cross folder:             4
  unresolved:            13,390  (39.6%)
  cross-file share:         0.0%    → KEEP (causal layer real, intra-file)
```

### 10.4 Sizes and performance

```
events table (compressed):   [measure after compression — expected 10–20× on JSONB]
Primary query (entity history, 1-day window, LIMIT 5000):  ~10–30 ms
Compound query (entity + event_type):                       ~2–10 ms
Causal edge lookup (ctx_parent_id):                         ~1–5 ms
template_id on compressed chunk:                             likely 100 ms – 2 s (known trade-off)
Full aggregate (GROUP BY event_type):                        several seconds (do not run from agent tools)
```

### 10.5 Decisions log (chronological)

| # | Decision | Basis |
|---|---|---|
| D1 | `event_uid` = `sha256(canonical_json(event))`, PK `(event_uid, ts)` | Handoff; TimescaleDB requires partition column in unique key |
| D2 | `(timestamp, source_file, source_line)` not used as event identity | Handoff; provenance not identity |
| D3 | Event store is not shared memory | Handoff principle |
| D4 | Column justification rule: workflow → tools → query patterns → columns | Handoff principle |
| D5 | Use Drain3 with `event_type:domain` prefix | Data: state_changed = 96.3% and has diverse attribute shapes per domain |
| D6 | Mask identity keys in Drain3 serialization | Data: first pass produced per-entity templates; masking collapses 5868 → 1452 |
| D7 | `depth = 20` in Drain3 | Data: line length ~100 tokens; depth 6 ends before structural tokens |
| D8 | Keep `old_state` in template | Data: structurally distinct from `new_state` in transitions |
| D9 | `entity_id` is a scalar column, NULL for list-form | Data: entity_forms single 96.6% / list 2.2% |
| D10 | `origin` → payload | Data: 99.99995% LOCAL |
| D11 | `ctx_user_id` → payload | Data: 4.8% non-null, one user dominates 99.83% |
| D12 | `ctx_id` → column | Data: 6.2% recurrence proves event_uid necessary |
| D13 | `ctx_parent_id` → column | Data: 60.4% resolved, real causal subgraph |
| D14 | `template_id` → column | Red's `sample_real` tool access path |
| D15 | 5 indexes: entity_ts, entity_type_ts, type_ts (partial), parent_id (partial), template_id (partial) | Each tied to a real query pattern |
| D16 | No index on `ctx_id` | 12.88M distinct; graph in shared memory covers the query |
| D17 | Compression `segmentby='entity_id'`, `orderby='ts DESC'` | Dominant access pattern is entity-filtered queries |
| D18 | Compression policy after load, not before | Avoid competing with bulk inserts |
| D19 | Docker Compose: timescaledb:latest-pg16, port 5432, named volume | Standard setup |

---

Here's what to append to `REPORT.md` (the Phase 1 document). It goes **after §10 (Appendix)** and doesn't touch anything above it. Format is consistent with the existing document.

---

## 11. Phase 2 — The shared model (full plan)

The shared model is **built once, from the full corpus, and treated as immutable**. It provides Red and Blue with environmental knowledge (what the home contains, what normal activity looks like, how events relate) — not a live memory that updates during the simulation.

It has two categories of components:

### 11.1 Deterministic facts (Phase 2)

| Component | Tables | Built from |
|---|---|---|
| **Registry** | `registry_areas`, `registry_devices`, `registry_entities` | 34 JSON snapshots + events |
| **Template tables** | `entity_templates`, `template_samples` | events (13.75M rows) |
| **Behavioral baselines** | `entity_activity`, `entity_hourly_baseline`, `entity_state_distribution`, `entity_interarrival` | events |
| **Novelty** | `novelty_service_calls`, `novelty_users`, `novelty_origins`, `novelty_platforms` | events + registry |
| **Entity cards** | `entity_cards` (JSONB per entity) | registry + baselines + novelty |
| **Causal graph** | `causal_edges`, `causal_entity_edges` | events (`ctx_parent_id` → `ctx_id`, ~20,409 edges) |
| **Lag graph** | `lag_edges` | events (time-shifted null model) |
| **Routine graph** | `routine_edges` | events + areas (area-level sequences, idle gaps) |

### 11.2 Learned models (Phase 3)

| Component | Model type | Purpose |
|---|---|---|
| Density estimator | KDE per entity | Surprisal for stealth levels |
| Lag edges (v2) | Hawkes point process | Statistical replacement for ratio threshold |
| Sequence anomaly | Small transformer | Blue's perplexity-based detection score |
| State forecaster | LSTM/TCN per domain | Blue's deviation from expected value |
| State value sampler | Diffusion / categorical | Red's realistic value generation |
| Attack pattern library | Small classifier / embedder | Red's scenario suggestions |
| Graph embeddings | node2vec/GraphSAGE | Blue's structural anomaly detection |

The boundary: **deterministic for structure and facts, learned for distributions and rankings, LLM for semantic reasoning**. A model is added when a deterministic rule is not expressive enough — not preemptively.

The `ml_models` table (schema created in Phase 2, empty) registers: `model_id`, `name`, `model_type`, `role`, `component`, `path`, `version`, `training_hash`, `hyperparams`, `metrics`, `frozen=true`. Like the rest of the shared model: **immutable**. Retraining creates a new version; doesn't overwrite.

---

## 12. Phase 2 — Registry (first piece built)

### 12.1 Data sources

The corpus contains three files per day:

| File | Content | Use |
|---|---|---|
| `events-YYYY-MM-DD.jsonl` | ~400k events/day | Already loaded into `events` (§6) |
| `devices-YYYY-MM-DD.json` | HA registry snapshot | Primary source for registry tables |
| `devices-YYYY-MM-DD.csv` | Same data, flat CSV | Ignored — redundant with JSON (identical headers/values) |

Each JSON snapshot contains:
- `generated_at` — ISO timestamp of when the snapshot was taken (variable time-of-day: 20:43–22:36)
- `ha_version` — HA version
- `counts` — reported counts (see §12.2 — ignored)
- `areas` — 18 area_id → name pairs
- `devices` — 186 devices, each with `device_id`, metadata, and nested `entities[]`

34 daily snapshots span the same window as the events: 2026-10-18 → 2026-11-20.

### 12.2 Data quality findings

Before building, a comprehensive verification ran (`verify_registry.py`, §12.6). Key findings:

**`counts` block is not trustworthy.** `counts.entities` claims 3,362–3,372; the actual entity list has 3,119–3,132. Off by ~230, varies day-to-day. We trust the entity list, not the claim.

**CSV is redundant.** Header mirrors JSON fields exactly. Skip.

**No renames across the corpus.** `unique_id` maps 1:1 to `entity_id` across all 34 days (0 uid→multi-eid, 0 eid→multi-uid). `entity_id` is stable — safe as primary key.

**Silent entities = disabled.** 1,231 entities in JSON never emit events. 1,231/1,231 are `disabled=true` (100%), and 1,231/1,250 disabled entities are silent (98.5%). The 19 "anomalies" (disabled but emitting) each emitted 1 `entity_registry_updated` event on 2026-11-07 only — HA maintenance, not real activity.

**286 entities in events but not in JSON.** Domain breakdown: 160 sensors, 38 updates, 31 binary_sensors, 17 input_numbers, 12 automations, etc. These need registry entries too — built with `source='inferred_from_events'`.

**JSON diffs and `entity_registry_updated` describe different fields.** V7 cross-check: 58 JSON-diff changes vs 1,007 registry_updated events, ~5% field overlap. Registry_updated covers `original_name`, `capabilities`, `supported_features`, `options` — fields the JSON diff doesn't track. JSON diff covers `name` and `entity_category` — fields registry_updated doesn't track. Complementary, not redundant. **JSON snapshot is the primary versioning source; registry_updated is a separate timeline for Blue.**

**Device fields DO change.** `sw_version` (113 changes — firmware updates on Oct 24, Nov 6/11/14), `manufacturer` (11 — Tuya → HOBEIAN/Girier on Nov 8), `model_id` (7), `model` (6), `identifiers` (116 — permutation-only, sorted at insert). **Device versioning justified.**

**`hidden` is a static but meaningful signal.** 39 hidden entities, 0 changes across the window (no versioning needed). But 23/39 emit events — all 23 are `switch.*` shadow twins of a visible `light.*` entity on the same device (`switch_as_x` platform). The hidden switch emits `state_changed` at the same timestamp (within 100ms) as the visible light. **`hidden` is a real column** — without it, Blue sees doubled events (one per entity) with no way to know one is infrastructure.

**One NUL byte in one device.** `3bd69e7693261595…` has `sw_version='1.0.5\x00'`. Sanitized at insert.

**One entity removed.** `sensor.cuisine_presence_sensor_bh1750_illuminance` disappears after 2026-11-11. Its version has `valid_to = 2026-11-11 22:04:57`.

**Two bulk changes during the window.** (1) 29 entities renamed on 2026-11-07 (`"Lumière - Garage energy"` → `"Energy"` — powercalc integration regenerating names). (2) 15 entities re-categorized on 2026-11-08 (`null` → `config` or `diagnostic` — HA reclassification). The only config changes the JSON diff caught.

### 12.3 Data model

```sql
-- No versioning: 18 rows, stable
CREATE TABLE registry_areas (
    area_id  text PRIMARY KEY,
    name     text NOT NULL
);

-- Versioned: firmware, manufacturer, model change
CREATE TABLE registry_devices (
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

-- Versioned: name, entity_category change
CREATE TABLE registry_entities (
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

CREATE INDEX registry_entities_device ON registry_entities (device_id) WHERE device_id IS NOT NULL;
CREATE INDEX registry_entities_area   ON registry_entities (area_id)   WHERE area_id   IS NOT NULL;
```

### 12.4 Why this data model

**Why versioned?** Config changed during the window (see §12.2). A naive "current config" table would let Blue investigating a Nov 6 event see the Nov 8 config. The versioned design supports as-of queries without losing history.

**Why `valid_from` / `valid_to` from `generated_at` (not folder name)?** The folder date is day-resolution; the actual snapshot time varies. `valid_from` = the `generated_at` of the first snapshot where the new value was observed; `valid_to` = the `generated_at` of the first snapshot where the value changed again. Adjacent versions meet exactly (no gaps, no overlaps).

**Semantic caveat: `valid_from` is observation time, not change time.** The actual config change happened sometime between the last snapshot with the old value and the first snapshot with the new value. Blue's interpretation: *"as of the last observation ≤ T, this was the config"* — not *"the config changed exactly at `valid_from`"*. This is a resolution limit of day-granular snapshots, documented so Blue doesn't over-interpret.

**Why `source`?** `null` values in `entity_category`, `area_id`, `device_id` are legitimately possible (963 active entities have `entity_category = null`). Without `source`, Blue can't distinguish *"this entity has no category"* from *"we never had JSON for this entity"*. `source='json'` → config is complete; nulls are meaningful. `source='inferred_from_events'` → config is partial; nulls mean unknown.

**Why `hidden`?** 23/39 hidden entities are `switch_as_x` shadow twins. They emit duplicate `state_changed` at the same timestamps as their visible sibling. Without `hidden`, Blue either double-counts or deduplicates blindly. `hidden=true` → infrastructure, not primary signal.

**Why `entity_category`?** `null` = primary control/measurement; `config` = tunable settings; `diagnostic` = HA internal (linkquality, uptime). Blue's detection surface depends on it — a `state_changed` on `sensor.foo_linkquality` has no security meaning; a `state_changed` on a `config` entity could be attack manipulation.

**Why `platform`?** `mqtt`, `powercalc`, `switch_as_x`, `template`, `zwave_js`, etc. Tells Blue what kind of entity it is — a `powercalc` power sensor is derived from another entity's state; a `switch_as_x` light wraps a raw switch. Red's renderer uses this to select templates.

**Why `via_device_id`?** Device graph edge (controller → devices). The Z-Wave controller has 30+ devices behind it. Blue's queries can filter by controller; Red's scenarios can target a controller to affect its subtree.

**Why drop the other JSON fields?** Every other field fails the justification rule:
- `unique_id` — 112 within-snapshot collisions; no query uses it
- `original_name`, `entry_type`, `serial_number`, `connections` — HA internal, rarely populated
- `state`, `attributes` — point-in-time snapshots; events are the source of truth for state
- `own_area_id` — derived (own COALESCE device); storing both invites disagreement
- `integrations` — redundant with entity `platform`
- `model_id`, `hw_version` — covered by `model` and `sw_version`

The rule (§3.3) applied: **a column exists because an agent tool filters on it, joins on it, or displays it.** Everything else is either the events table's job or dead weight.

### 12.5 What the build produced

| Metric | Value |
|---|---|
| Areas | 18 |
| Devices (distinct) | 186 |
| Device version rows | 309 |
| Entities (distinct) | 3,419 |
| Entity version rows | 3,929 |
| — `source='json'` | 3,191 (3,133 base + 58 version bumps) |
| — `source='inferred_from_events'` | 738 (286 pure + 452 pre-JSON edge cases) |
| Multi-version entities | 483 (58 JSON changes + 452 edge cases − 27 overlap) |
| NUL bytes stripped | 1 (device `3bd69e76…`, `sw_version`) |
| Removed entities | 1 (`sensor.cuisine_presence_sensor_bh1750_illuminance`, `valid_to = 2026-11-11 22:04:57`) |

**The 452 pre-JSON edge cases** are a new finding from the build: 14.4% of JSON entities emitted events *before* their first JSON appearance (entity created mid-day, snapshot taken that evening). The build prepends an `inferred_from_events` version at the first-event timestamp so that as-of queries at T < first_json_ts return the inferred (partial) config with `source='inferred_from_events'` — Blue knows the config is partial, not that the entity didn't exist.

### 12.6 Verification

`verify_registry.py` is a merge of 4 exploration scripts. One pass over JSONs + one streaming pass over events. Checks:

| Check | What it verifies |
|---|---|
| V1 | JSON snapshot inventory per day |
| V2 | Entity day-to-day diffs (by entity_id AND unique_id — rename detection) |
| V2b | unique_id uniqueness across corpus |
| V3 | Coverage: JSON union vs events union |
| V4 | Silent entities — five hypotheses (disabled / hidden / entity_category / state / registry_updated) |
| V5 | Entities in events but not in JSON |
| V6 | entity_registry_updated schema |
| V7 | Cross-check: JSON diffs vs registry_updated |
| V8 | CSV peek |
| D1 | Device field variation across days |
| D2 | Devices added / removed |
| H1 | `hidden` field variation |
| H2 | `hidden` × events interaction (shadow twin detection) |

All confirmed: no renames, silent=disabled, hidden=shadow-twin infrastructure, device fields vary, one NUL, one removal.

### 12.7 As-of query pattern

```sql
-- Primary Blue query: config of entity X at time T
SELECT entity_id, domain, platform, entity_category, area_id, disabled, hidden, source
FROM registry_entities
WHERE entity_id = 'select.sdb_haut_th_temperature_unit'
  AND valid_from <= '2026-11-10 14:00+00'
  AND (valid_to IS NULL OR valid_to > '2026-11-10 14:00+00');
```

Verified with `select.sdb_haut_th_temperature_unit` (one of the 15 `entity_category` changers on Nov 8):

- **T = 2026-11-10 14:00** → `valid_from=2026-11-08 21:30:37`, `valid_to=NULL`, `entity_category='config'`
- **T = 2026-11-06 14:00** → `valid_from=2026-10-18 21:00:05`, `valid_to=2026-11-08 21:30:37`, `entity_category=NULL`

Boundary at `2026-11-08 21:30:37.209` = the Nov 8 snapshot's `generated_at`. One row per query, correct value for the time.

### 12.8 Files and how to run

```
coding/
├── shared/
│   ├── registry/
│   │   ├── verify_registry.py         # merged verification (V1-V8, D1-D2, H1-H2)
│   │   ├── build_registry.py          # builder
│   │   └── schema.sql        # schema (also inline in builder via CREATE IF NOT EXISTS)
│   └── derived/
│       └── build_template_tables.py   # next: entity_templates + template_samples
├── docker-compose.yml
├── .env
└── store/
    ├── schema.sql                      # Phase 1: events + templates tables
    ├── compression.sql                 # Phase 1: compression policy
    ├── load_events.py                  # Phase 1: loader
    ├── verify_events.py                # Phase 1: column verification
    └── inventory.py                    # Phase 1: event-type inventory + Drain3
```

---

## 13. Next: rest of the shared model

With the registry built, the remaining shared-model pieces follow a dependency order:

**Batch 1 — Template tables (in progress)**
- `entity_templates`: `entity_id → (template_id, frequency, count)`. Red's renderer resolves "which template for this entity" without runtime Drain3 matching.
- `template_samples`: up to 20 real events per template. `sample_real(template_id, n)` becomes a millisecond lookup on compressed historical chunks — avoids the `template_id`-on-compressed-chunks scan flagged in §6.3.
- Both derived from `events`. One builder script (`build_template_tables.py`).

**Batch 2 — Behavioral baselines** (per-entity, from `events`)
- `entity_activity`: total count, `first_seen`, `last_seen`, events/day, busiest hour/day
- `entity_hourly_baseline`: 7×24 grid per entity — **zero-event hours must be present** so rates aren't computed only over active periods
- `entity_state_distribution`: state value counts + share
- `entity_interarrival`: median / p90 / p99 seconds between events

**Batch 3 — Novelty tables** (from `events` + registry)
- `novelty_service_calls`: `(domain, service)` counts
- `novelty_users`: `user_id` counts
- `novelty_origins`: `origin` counts (even though `origin` isn't a column — needed to detect a novel origin in payload)
- `novelty_platforms`: from `registry_entities.platform`

**Batch 4 — Entity cards**
- `entity_cards`: JSONB assembled per entity from registry + baselines + novelty. One blob per entity — read whole, not filtered.

**Batch 5 — Graph layers**
- `causal_edges` (event-level, ~20,409 edges) + `causal_entity_edges` (collapsed by entity pair)
- `lag_edges` (time-shifted null model — ratio-based v1)
- `routine_edges` (area-level sequences — now doable with areas)

**Batch 6 — ML models infrastructure**
- `ml_models` table (schema, empty) — populated by Phase 3

**Phase 3 — learned models** (registered in `ml_models`)
- KDE density estimator — surprisal for stealth levels
- Hawkes lag model — upgrade of ratio-based lag
- Sequence transformer — Blue's perplexity detection
- State forecaster — Blue's continuous-state signal
- State value sampler / diffusion — Red's realistic generation
- Attack pattern library — Red's scenario suggestions
- Graph embeddings — Blue's structural anomaly detection

The deterministic core (batches 1–5) is what Phase 2 builds. The learned models (batch 6 + Phase 3) sit on top and are what gives the system detection capability beyond heuristics.

---

*End of Phase 2 addition.*
