CREATE EXTENSION IF NOT EXISTS timescaledb;

CREATE TABLE templates (
    template_id   text        PRIMARY KEY,
    event_type    text        NOT NULL,
    text          text        NOT NULL,
    params_schema jsonb,
    created_at    timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE events (
    ts            timestamptz NOT NULL,
    event_uid     text        NOT NULL,
    entity_id     text,
    event_type    text        NOT NULL,
    ctx_id        text,
    ctx_parent_id text,
    template_id   text,
    payload       jsonb       NOT NULL,
    PRIMARY KEY (event_uid, ts)
);

SELECT create_hypertable(
    'events',
    'ts',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists => TRUE
);

-- entity history, no type filter
CREATE INDEX events_entity_ts
    ON events (entity_id, ts DESC)
    WHERE entity_id IS NOT NULL;

-- entity history, filtered by event_type (automation.*, light on/off, ...)
CREATE INDEX events_entity_type_ts
    ON events (entity_id, event_type, ts DESC)
    WHERE entity_id IS NOT NULL;

-- cross-entity queries by type (call_service etc.)
CREATE INDEX events_type_ts
    ON events (event_type, ts DESC)
    WHERE event_type <> 'state_changed';

-- causal graph edges
CREATE INDEX events_parent_id
    ON events (ctx_parent_id)
    WHERE ctx_parent_id IS NOT NULL;

-- Red's sample_real
CREATE INDEX events_template_id
    ON events (template_id)
    WHERE template_id IS NOT NULL;

ALTER TABLE events SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'entity_id',
    timescaledb.compress_orderby   = 'ts DESC'
);