{{ config(
    materialized='table',
    schema='gold'
) }}

with
    daily_summary as (

        select
            hospital_id,
            test_date,

            count(*) as total_tests,
            count(distinct patient_id) as unique_patients,
            count(distinct doctor_id) as active_doctors,

            count_if(upper(result_status) = 'ABNORMAL') as abnormal_tests,

            count_if(upper(result_status) = 'CRITICAL') as critical_tests

        from {{ ref('lab_results') }}

        group by hospital_id, test_date

    ),

    daily_metrics as (

        select
            *,
            round(100.0 * abnormal_tests / nullif(total_tests, 0), 2) as abnormal_rate,

            round(100.0 * critical_tests / nullif(total_tests, 0), 2) as critical_rate,

            lag(total_tests) over (
                partition by hospital_id order by test_date
            ) as previous_day_total_tests

        from daily_summary

    )

select
    d.hospital_id,
    h.hospital_name,
    h.city,
    h.state,
    d.test_date,

    d.total_tests,
    d.unique_patients,
    d.active_doctors,
    d.abnormal_tests,
    d.critical_tests,
    d.abnormal_rate,
    d.critical_rate,
    d.previous_day_total_tests,

    round(
        100.0
        * (d.total_tests - d.previous_day_total_tests)
        / nullif(d.previous_day_total_tests, 0),
        2
    ) as test_volume_change_pct

from daily_metrics d

left join {{ ref('hospitals') }} h on d.hospital_id = h.hospital_id
