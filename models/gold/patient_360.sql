{{ config(
    materialized='table',
    schema='gold'
) }}

with
    patients as (select * from {{ ref('patients') }}),

    hospitals as (select * from {{ ref('hospitals') }}),

    insurance_providers as (select * from {{ ref('insurance_providers') }}),

    lab_summary as (

        select
            patient_id,
            count(*) as total_tests,

            count_if(upper(result_status) = 'ABNORMAL') as abnormal_tests,

            count_if(upper(result_status) = 'CRITICAL') as critical_tests,

            max(test_date) as last_test_date

        from {{ ref('lab_results') }}
        group by patient_id

    )

select
    p.patient_id,
    concat_ws(' ', p.first_name, p.last_name) as patient_name,
    p.date_of_birth,
    timestampdiff(year, p.date_of_birth, current_date()) as age,
    p.gender,
    p.city,
    p.state,

    p.registered_hospital_id,
    h.hospital_name,
    h.hospital_type,

    p.insurance_provider_id,
    i.provider_name,

    coalesce(l.total_tests, 0) as total_tests,
    coalesce(l.abnormal_tests, 0) as abnormal_tests,
    coalesce(l.critical_tests, 0) as critical_tests,
    l.last_test_date

from patients p

left join hospitals h on p.registered_hospital_id = h.hospital_id

left join insurance_providers i on p.insurance_provider_id = i.insurance_provider_id

left join lab_summary l on p.patient_id = l.patient_id
