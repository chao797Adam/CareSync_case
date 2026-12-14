with
    silver_count as (select count(*) as total from {{ ref('patients') }}),

    gold_count as (select count(*) as total from {{ ref('patient_360') }})

select s.total as silver_total, g.total as gold_total

from silver_count s
cross join gold_count g

where s.total <> g.total
