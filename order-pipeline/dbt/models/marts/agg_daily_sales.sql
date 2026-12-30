-- The numbers a shop manager looks at, per day of purchase. A day without orders still gets a row.
with span as (
    select min(purchased_at)::date as first_day, max(purchased_at)::date as last_day from {{ ref('fct_orders') }}
),
daily as (
    select
        order_date,
        count(*)                                                as orders,
        count(*) filter (where not is_sold)                     as canceled,
        sum(product_value) filter (where is_sold)               as gmv,
        sum(freight_value) filter (where is_sold)               as freight,
        count(*) filter (where is_sold)                         as sold,
        count(*) filter (where status = 'delivered')            as delivered,
        count(*) filter (where status = 'delivered' and is_late) as late,
        avg(days_to_deliver) filter (where status = 'delivered') as days_to_deliver
    from {{ ref('fct_orders') }} group by 1
)
select
    d.date_day,
    d.year_month,
    d.is_weekend,
    coalesce(s.orders, 0)                               as orders,
    coalesce(s.canceled, 0)                             as canceled,
    coalesce(s.gmv, 0)                                  as gmv,
    coalesce(s.freight, 0)                              as freight,
    round(s.gmv / nullif(s.sold, 0), 2)                 as avg_order_value,
    coalesce(s.delivered, 0)                            as delivered,
    coalesce(s.late, 0)                                 as delivered_late,
    round(s.late::numeric / nullif(s.delivered, 0), 4)  as late_rate,
    round(s.days_to_deliver, 1)                         as avg_days_to_deliver
from span
join {{ ref('dim_date') }} d on d.date_day between span.first_day and span.last_day
left join daily s on s.order_date = d.date_day
