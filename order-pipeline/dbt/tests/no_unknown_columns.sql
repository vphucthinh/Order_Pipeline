-- Warn when the source got a new column in "orders" that we do not use yet.
{{ config(severity='warn') }}
select distinct key as new_column
from (select payload from {{ source('raw', 'cdc_events') }} where source_table = 'orders' and op <> 'd' order by event_id desc limit 5000) e,
     jsonb_object_keys(e.payload -> 'after') as key
where key not in ('order_id', 'customer_id', 'status', 'purchased_at', 'approved_at', 'shipped_at', 'delivered_at', 'promised_on',
                  'changed_at', 'updated_at')
