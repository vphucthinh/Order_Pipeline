-- Sales per day and product category
select i.order_date as date_day, p.category, count(distinct i.order_id) as orders, count(*) as items, sum(i.price) as gmv
from {{ ref('fct_order_items') }} i
join {{ ref('dim_product') }} p using (product_id)
where i.is_sold
group by 1, 2
