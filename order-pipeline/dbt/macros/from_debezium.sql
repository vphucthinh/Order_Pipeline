{# Debezium sends a date as the number of days since 1970-01-01 ... #}
{% macro epoch_day(field) -%}
    (date '1970-01-01' + (r ->> '{{ field }}')::int)
{%- endmacro %}

{# ... and a timestamp as the number of microseconds #}
{% macro epoch_micros(field) -%}
    (timestamp '1970-01-01' + (r ->> '{{ field }}')::bigint * interval '1 microsecond')
{%- endmacro %}

{# The messages of one source table that came in since the last run. "r" is the row itself. #}
{% macro new_events(table) -%}
    select event_id, op, source_lsn, source_ts, loaded_at,
           case when op = 'd' then payload -> 'before' else payload -> 'after' end as r
    from {{ source('raw', 'cdc_events') }}
    where source_table = '{{ table }}'
    {% if is_incremental() %}
      and event_id > (select coalesce(max(event_id), 0) from {{ this }})
    {% endif %}
{%- endmacro %}
