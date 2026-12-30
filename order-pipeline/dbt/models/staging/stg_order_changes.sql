{{ config(unique_key='event_id') }}
-- One row per change of an order, with real column types. Nothing is thrown away here: the history is built from it.
with e as ({{ new_events('orders') }})
select
    event_id, op, source_lsn, source_ts, loaded_at,
    r ->> 'order_id'                    as order_id,
    r ->> 'customer_id'                 as customer_id,
    r ->> 'status'                      as status,
    {{ epoch_micros('purchased_at') }}  as purchased_at,
    {{ epoch_micros('approved_at') }}   as approved_at,
    {{ epoch_micros('shipped_at') }}    as shipped_at,
    {{ epoch_micros('delivered_at') }}  as delivered_at,
    {{ epoch_day('promised_on') }}      as promised_on,
    {{ epoch_micros('changed_at') }}    as changed_at
from e
