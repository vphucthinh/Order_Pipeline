-- Every order that is not deleted must be either in the reports or in quarantine.
with a as (select count(*) n from {{ ref('int_orders_checked') }}),
     b as (select (select count(*) from {{ ref('fct_orders') }}) + (select count(*) from {{ ref('quarantine_orders') }}) n)
select a.n as expected, b.n as found from a, b where a.n <> b.n
