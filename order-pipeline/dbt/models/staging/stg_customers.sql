{{ config(unique_key='customer_id') }}
with e as ({{ new_events('customers') }})
select distinct on (r ->> 'customer_id')
    event_id, op, r ->> 'customer_id' as customer_id, r ->> 'person_id' as person_id, r ->> 'city' as city, r ->> 'state' as state
from e
order by r ->> 'customer_id', source_lsn desc, event_id desc
