-- One row per order, latest state, only orders that make sense.
with items as (
    select order_id, count(*) as items, count(distinct seller_id) as sellers, sum(price) as product_value, sum(freight) as freight_value
    from {{ ref('stg_order_items') }} where op <> 'd' group by 1
),
payments as (
    select order_id, sum(value) as paid_value, max(installments) as installments,
           (array_agg(payment_type order by value desc, payment_no))[1] as payment_type
    from {{ ref('stg_order_payments') }} where op <> 'd' group by 1
)
select
    o.order_id,
    c.person_id,
    o.status,
    o.purchased_at::date                                                               as order_date,
    o.purchased_at, o.approved_at, o.shipped_at, o.delivered_at, o.promised_on,
    o.status not in ('canceled', 'unavailable')                                        as is_sold,
    coalesce(i.items, 0)                                                               as items,
    coalesce(i.sellers, 0)                                                             as sellers,
    coalesce(i.product_value, 0)                                                       as product_value,
    coalesce(i.freight_value, 0)                                                       as freight_value,
    coalesce(p.paid_value, 0)                                                          as paid_value,
    p.payment_type,
    p.installments,
    round(extract(epoch from o.delivered_at - o.purchased_at) / 86400, 1)              as days_to_deliver,
    case when o.delivered_at is not null then o.delivered_at::date > o.promised_on end as is_late,
    o.changed_at
from {{ ref('int_orders_checked') }} o
left join {{ ref('stg_customers') }} c using (customer_id)
left join items i using (order_id)
left join payments p using (order_id)
where o.problem is null
