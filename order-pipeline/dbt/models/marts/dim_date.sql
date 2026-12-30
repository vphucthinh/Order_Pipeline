select
    day::date                              as date_day,
    extract(year from day)::int            as year,
    extract(month from day)::int           as month,
    to_char(day, 'YYYY-MM')                as year_month,
    extract(isodow from day)::int          as weekday,
    extract(isodow from day) in (6, 7)     as is_weekend
from generate_series(date '2016-01-01', date '2018-12-31', interval '1 day') as day
