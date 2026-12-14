{{
    config(
        materialized='table',
        schema='silver'
    )
}}

select
    *, current_timestamp() as insert_timestamp, current_timestamp() as update_timestamp

from {{ source('bronze', 'hospitals') }}
