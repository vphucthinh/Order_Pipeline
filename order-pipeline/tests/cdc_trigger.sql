-- Test only: writes changes in Debezium's shape, so the tests need no Kafka and no Debezium.
CREATE TABLE replay.fake_cdc (n bigint GENERATED ALWAYS AS IDENTITY, topic text, message jsonb);

CREATE FUNCTION replay.debezium_row(r jsonb) RETURNS jsonb LANGUAGE sql AS $$
    SELECT r || coalesce((SELECT jsonb_object_agg(key, CASE
        WHEN value = 'null' THEN value
        WHEN key = 'promised_on' THEN to_jsonb((value #>> '{}')::date - date '1970-01-01')
        WHEN key IN ('price', 'freight', 'value') THEN to_jsonb(value #>> '{}')
        ELSE to_jsonb((extract(epoch FROM (value #>> '{}')::timestamp) * 1000000)::bigint) END)
        FROM jsonb_each(r) WHERE key IN ('promised_on', 'price', 'freight', 'value', 'purchased_at', 'approved_at', 'shipped_at', 'delivered_at', 'changed_at')), '{}') $$;

CREATE FUNCTION replay.capture() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO replay.fake_cdc (topic, message) SELECT 'shop.public.' || TG_TABLE_NAME, jsonb_build_object(
        'before', CASE WHEN TG_OP = 'DELETE' THEN replay.debezium_row(to_jsonb(OLD)) END,
        'after', CASE WHEN TG_OP <> 'DELETE' THEN replay.debezium_row(to_jsonb(NEW)) END,
        'op', CASE TG_OP WHEN 'INSERT' THEN 'c' WHEN 'UPDATE' THEN 'u' ELSE 'd' END,
        'source', jsonb_build_object('table', TG_TABLE_NAME, 'ts_ms', (extract(epoch FROM clock_timestamp()) * 1000)::bigint,
                                     'lsn', pg_current_wal_insert_lsn() - '0/0'::pg_lsn));
    RETURN NULL;
END $$;
DO $$ DECLARE t text; BEGIN
    FOREACH t IN ARRAY ARRAY['customers', 'sellers', 'products', 'orders', 'order_items', 'order_payments'] LOOP
        EXECUTE format('CREATE TRIGGER capture AFTER INSERT OR UPDATE OR DELETE ON %I FOR EACH ROW EXECUTE FUNCTION replay.capture()', t);
    END LOOP;
END $$;
