-- The same order line twice would count its money twice.
select order_id, item_no from {{ ref('fct_order_items') }} group by 1, 2 having count(*) > 1
