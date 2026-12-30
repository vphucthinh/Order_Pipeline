-- The daily table and the order lines must tell the same amount of money.
with a as (select coalesce(sum(gmv), 0) v from {{ ref('agg_daily_sales') }}),
     b as (select coalesce(sum(price), 0) v from {{ ref('fct_order_items') }} where is_sold)
select a.v as daily, b.v as lines from a, b where a.v <> b.v
