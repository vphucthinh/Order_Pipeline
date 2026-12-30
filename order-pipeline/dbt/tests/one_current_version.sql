-- An order has exactly one current row in its history.
select order_id from {{ ref('dim_order_history') }} group by 1 having count(*) filter (where is_current) <> 1
