{{ config(
    materialized='table',
    schema='silver'
) }}

select
    cast(insurance_provider_id as int) as insurance_provider_id,
    provider_name,
    provider_type,
    contact_email,
    coverage_region,
    source_file,
    ingested_at,
    current_timestamp() as insert_timestamp,
    current_timestamp() as update_timestamp

from {{ source('bronze', 'insurance_providers') }}
