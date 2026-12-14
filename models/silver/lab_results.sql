{{ config(
    materialized='incremental',
    incremental_strategy='append',
    schema='silver'
) }}

select
    cast(lab_result_id as bigint) as lab_result_id,
    cast(patient_id as bigint) as patient_id,
    cast(hospital_id as bigint) as hospital_id,
    cast(doctor_id as bigint) as doctor_id,
    test_name,
    cast(test_date as date) as test_date,
    cast(result_value as double) as result_value,
    result_unit,
    result_status,
    cast(reported_at as timestamp) as reported_at,
    _rescued_data,
    source_file,
    ingested_at,
    current_timestamp() as insert_timestamp,
    current_timestamp() as update_timestamp

from {{ source('bronze', 'lab_results') }}

{% if is_incremental() %}

    where
        ingested_at > (
            select coalesce(max(ingested_at), cast('1900-01-01' as timestamp))
            from {{ this }}
        )

{% endif %}
