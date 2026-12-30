-- How the pipeline itself is doing, per hour of real time. Snapshot rows are left out: they are old by nature.
select
    date_trunc('hour', loaded_at)                                                      as loaded_hour,
    count(*)                                                                           as events,
    round(percentile_cont(0.5) within group (order by seconds)::numeric, 2)            as delay_median_s,
    round(percentile_cont(0.95) within group (order by seconds)::numeric, 2)           as delay_p95_s,
    round(max(seconds)::numeric, 2)                                                    as delay_max_s
from (
    select loaded_at, extract(epoch from loaded_at - source_ts) as seconds
    from {{ source('raw', 'cdc_events') }} where op <> 'r'
) e
group by 1
