-- A version starts at the moment the one before it ended.
select * from (
    select order_id, version, valid_from, lag(valid_to) over (partition by order_id order by version) as before_ended
    from {{ ref('dim_order_history') }}
) h
where version > 1 and valid_from is distinct from before_ended
