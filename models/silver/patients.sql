{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='patient_id',
        merge_exclude_columns=['insert_timestamp'],
        schema='silver'
    )
}}

select
    *, current_timestamp() as insert_timestamp, current_timestamp() as update_timestamp

from {{ source('bronze', 'patients') }}

{% if is_incremental() %}

    where
        updated_at > (
            select coalesce(max(updated_at), cast('1900-01-01' as timestamp))
            from {{ this }}
        )

{% endif %}
