{{ config(unique_key='seller_id') }}
with e as ({{ new_events('sellers') }})
select distinct on (r ->> 'seller_id')
    event_id, op, r ->> 'seller_id' as seller_id, r ->> 'city' as city, r ->> 'state' as state
from e
order by r ->> 'seller_id', source_lsn desc, event_id desc
