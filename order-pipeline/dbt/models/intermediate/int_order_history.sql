-- The life of every order (slowly changing dimension, type 2): one row per status, with the time it was valid.
with once as (
    -- Debezium may send the same change again after a restart. The log position gives the copies away.
    select distinct on (order_id, source_lsn, op) *
    from {{ ref('stg_order_changes') }}
    where op <> 'd'
    order by order_id, source_lsn, op, event_id
),
compared as (
    select *, lag(status) over (partition by order_id order by source_lsn, event_id) as previous_status
    from once
)
select
    order_id,
    row_number() over w                as version,
    status,
    previous_status,
    changed_at                         as valid_from,
    lead(changed_at) over w            as valid_to,
    lead(order_id) over w is null      as is_current,
    source_lsn,
    source_ts
from compared
where status is distinct from previous_status
window w as (partition by order_id order by source_lsn, event_id)
