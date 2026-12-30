-- Orders kept out of the reports, with the reason. Someone at the shop has to correct them at the source.
select order_id, problem, status, purchased_at, delivered_at, promised_on
from {{ ref('int_orders_checked') }}
where problem is not null
