{{ config(unique_key=['order_id', 'payment_no']) }}
-- Latest version of every payment
with e as ({{ new_events('order_payments') }})
select distinct on (r ->> 'order_id', (r ->> 'payment_no')::int)
    event_id, op,
    r ->> 'order_id'                    as order_id,
    (r ->> 'payment_no')::int           as payment_no,
    r ->> 'type'                        as payment_type,
    (r ->> 'installments')::int         as installments,
    (r ->> 'value')::numeric(10, 2)     as value
from e
order by r ->> 'order_id', (r ->> 'payment_no')::int, source_lsn desc, event_id desc
