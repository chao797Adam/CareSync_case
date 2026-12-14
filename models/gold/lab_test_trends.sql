{{ config(
    materialized='table',
    schema='gold'
) }}

with
    monthly_summary as (

        select
            l.test_name,
            c.year,
            c.month,
            c.year_month,
            c.year_month_key,

            count(*) as total_tests,

            count_if(upper(l.result_status) = 'ABNORMAL') as abnormal_tests,

            count_if(upper(l.result_status) = 'CRITICAL') as critical_tests

        from {{ ref('lab_results') }} l

        left join {{ ref('calendar') }} c on l.test_date = c.date

        group by l.test_name, c.year, c.month, c.year_month, c.year_month_key

    ),

    monthly_metrics as (

        select
            *,

            round(100.0 * abnormal_tests / nullif(total_tests, 0), 2) as abnormal_rate,

            round(100.0 * critical_tests / nullif(total_tests, 0), 2) as critical_rate

        from monthly_summary

    ),

    monthly_trends as (

        select
            *,

            lag(abnormal_rate) over (
                partition by test_name order by year_month_key
            ) as previous_month_abnormal_rate

        from monthly_metrics

    )

select
    test_name,
    year,
    month,
    year_month,
    year_month_key,
    total_tests,
    abnormal_tests,
    critical_tests,
    abnormal_rate,
    critical_rate,
    previous_month_abnormal_rate,

    round(abnormal_rate - previous_month_abnormal_rate, 2) as mom_abnormal_rate_change

from monthly_trends
