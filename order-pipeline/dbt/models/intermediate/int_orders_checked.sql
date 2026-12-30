-- The latest state of every order, and what is wrong with it, if anything.
with latest as (
    select distinct on (order_id) *
    from {{ ref('stg_order_changes') }}
    order by order_id, source_lsn desc, event_id desc
),
bad_items as (
    select distinct order_id from {{ ref('stg_order_items') }} where op <> 'd' and (price <= 0 or freight < 0)
)
select l.*,
    case
        when l.promised_on < l.purchased_at::date then 'promised before it was bought'
        when l.delivered_at < l.purchased_at then 'delivered before it was bought'
        when l.status = 'delivered' and l.delivered_at is null then 'delivered without a date'
        when b.order_id is not null then 'price or freight is not possible'
    end as problem
from latest l
left join bad_items b using (order_id)
where l.op <> 'd'
