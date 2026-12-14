{{ config(
    materialized='table',
    schema='silver'
) }}

with
    dates as (

        select
            explode(
                sequence(to_date('1940-01-01'), to_date('2030-12-31'), interval 1 day)
            ) as calendar_date

    )

select
    cast(date_format(calendar_date, 'yyyyMMdd') as int) as date_key,
    calendar_date as date,

    year(calendar_date) as year,
    quarter(calendar_date) as quarter,
    ((month(calendar_date) - 1) % 3) + 1 as month_of_quarter,

    month(calendar_date) as month,
    date_format(calendar_date, 'MMMM') as month_name,
    date_format(calendar_date, 'MMM') as month_name_short,

    concat(year(calendar_date), '-', lpad(month(calendar_date), 2, '0')) as year_month,
    concat(year(calendar_date), lpad(month(calendar_date), 2, '0')) as year_month_key,

    weekofyear(calendar_date) as week_of_year,
    concat(
        year(calendar_date), '-W', lpad(weekofyear(calendar_date), 2, '0')
    ) as year_week,

    day(calendar_date) as day_of_month,
    dayofyear(calendar_date) as day_of_year,

    weekday(calendar_date) + 1 as iso_day_of_week,
    dayofweek(calendar_date) as us_day_of_week,

    date_format(calendar_date, 'EEEE') as day_name,
    date_format(calendar_date, 'E') as day_name_short,

    case when dayofweek(calendar_date) in (1, 7) then true else false end as is_weekend,

    case
        when calendar_date = trunc(calendar_date, 'month') then true else false
    end as is_month_start,

    case
        when calendar_date = last_day(calendar_date) then true else false
    end as is_month_end,

    case
        when calendar_date = trunc(calendar_date, 'quarter') then true else false
    end as is_quarter_start,

    case
        when calendar_date = date_sub(add_months(trunc(calendar_date, 'quarter'), 3), 1)
        then true
        else false
    end as is_quarter_end,

    case
        when calendar_date = trunc(calendar_date, 'year') then true else false
    end as is_year_start,

    case
        when calendar_date = date_sub(add_months(trunc(calendar_date, 'year'), 12), 1)
        then true
        else false
    end as is_year_end,

    trunc(calendar_date, 'week') as week_start_date,
    date_add(trunc(calendar_date, 'week'), 6) as week_end_date,

    trunc(calendar_date, 'month') as month_start_date,
    last_day(calendar_date) as month_end_date,

    trunc(calendar_date, 'quarter') as quarter_start_date,
    date_sub(add_months(trunc(calendar_date, 'quarter'), 3), 1) as quarter_end_date,

    trunc(calendar_date, 'year') as year_start_date,
    date_sub(add_months(trunc(calendar_date, 'year'), 12), 1) as year_end_date,

    case
        when
            (year(calendar_date) % 400 = 0)
            or (year(calendar_date) % 4 = 0 and year(calendar_date) % 100 <> 0)
        then true
        else false
    end as is_leap_year

from dates
