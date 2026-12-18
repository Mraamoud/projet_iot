-- registry_schema.sql — the versioned registry tables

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

CREATE INDEX IF NOT EXISTS registry_devices_as_of
    ON registry_devices (device_id, valid_from DESC);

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

CREATE INDEX IF NOT EXISTS registry_entities_as_of
    ON registry_entities (entity_id, valid_from DESC);
CREATE INDEX IF NOT EXISTS registry_entities_device
    ON registry_entities (device_id) WHERE device_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS registry_entities_area
    ON registry_entities (area_id) WHERE area_id IS NOT NULL;