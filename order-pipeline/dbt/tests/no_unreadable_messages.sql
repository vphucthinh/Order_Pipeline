-- Warn when messages wait in the dead letter table.
{{ config(severity='warn') }}
select * from {{ source('raw', 'dead_letters') }}
