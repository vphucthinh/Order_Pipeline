-- One row per order line.
-- An inner join on purpose: a line can reach the warehouse a moment before its order. The next run picks it up.
select i.order_id, i.item_no, i.product_id, i.seller_id, o.order_date, o.is_sold, i.price, i.freight
from {{ ref('stg_order_items') }} i
join {{ ref('fct_orders') }} o using (order_id)
where i.op <> 'd'
