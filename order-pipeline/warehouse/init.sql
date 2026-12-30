-- The landing area. dbt builds everything else from here.
CREATE SCHEMA raw;

CREATE TABLE raw.cdc_events (
    event_id        bigint GENERATED ALWAYS AS IDENTITY,
    topic           text   NOT NULL,
    kafka_partition int    NOT NULL,
    kafka_offset    bigint NOT NULL,
    source_table    text   NOT NULL,        -- orders, order_items, ...
    op              text   NOT NULL,        -- r = snapshot, c = insert, u = update, d = delete
    source_lsn      bigint,                 -- position in the source's log: the true order of changes
    source_ts       timestamptz,            -- when the source committed the change
    payload         jsonb  NOT NULL,        -- the whole message, untouched
    loaded_at       timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (topic, kafka_partition, kafka_offset)      -- the same message can never be stored twice
);
CREATE UNIQUE INDEX ON raw.cdc_events (event_id);
CREATE INDEX ON raw.cdc_events (source_table, event_id);

-- Messages we could not read. They wait here for a person, and the pipeline goes on.
CREATE TABLE raw.dead_letters (
    topic text, kafka_partition int, kafka_offset bigint, message text, reason text, loaded_at timestamptz DEFAULT clock_timestamp(),
    PRIMARY KEY (topic, kafka_partition, kafka_offset)
);
