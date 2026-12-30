{{ config(unique_key='product_id') }}
with e as ({{ new_events('products') }})
select distinct on (r ->> 'product_id')
    event_id, op, r ->> 'product_id' as product_id, r ->> 'category' as category, (r ->> 'weight_g')::int as weight_g
from e
order by r ->> 'product_id', source_lsn desc, event_id desc
