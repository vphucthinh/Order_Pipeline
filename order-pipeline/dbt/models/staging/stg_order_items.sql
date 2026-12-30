{{ config(unique_key=['order_id', 'item_no']) }}
-- Latest version of every order line
with e as ({{ new_events('order_items') }})
select distinct on (r ->> 'order_id', (r ->> 'item_no')::int)
    event_id, op,
    r ->> 'order_id'                    as order_id,
    (r ->> 'item_no')::int              as item_no,
    r ->> 'product_id'                  as product_id,
    r ->> 'seller_id'                   as seller_id,
    (r ->> 'price')::numeric(10, 2)     as price,
    (r ->> 'freight')::numeric(10, 2)   as freight
from e
order by r ->> 'order_id', (r ->> 'item_no')::int, source_lsn desc, event_id desc
