-- One row per real person. The shop makes a new customer_id for every order, person_id stays the same.
select
    c.person_id,
    (array_agg(c.city order by o.purchased_at desc))[1]    as city,
    (array_agg(c.state order by o.purchased_at desc))[1]   as state,
    min(o.purchased_at)                                    as first_order_at,
    count(*)                                               as orders,
    count(*) > 1                                           as is_returning
from {{ ref('stg_customers') }} c
join {{ ref('int_orders_checked') }} o using (customer_id)
where c.op <> 'd' and o.problem is null
group by 1
