-- A finished order that changes again. Reported as a warning: a refund is a good reason.
{{ config(severity='warn') }}
select order_id, version, previous_status, status
from {{ ref('dim_order_history') }}
where previous_status in ('delivered', 'canceled', 'unavailable')
