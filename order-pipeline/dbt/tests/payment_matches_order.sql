-- Paid amount and order amount differ by more than 1 BRL. Known in this dataset (vouchers, interest), so only a warning.
{{ config(severity='warn') }}
select order_id, product_value + freight_value as expected, paid_value
from {{ ref('fct_orders') }}
where items > 0 and paid_value > 0 and abs(product_value + freight_value - paid_value) > 1
