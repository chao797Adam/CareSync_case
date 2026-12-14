with
    silver_total as (select count(*) as total from {{ ref('lab_results') }}),

    gold_totals as (

        select 'patient_360' as model_name, sum(total_tests) as total
        from {{ ref('patient_360') }}

        union all

        select 'hospital_daily_summary' as model_name, sum(total_tests) as total
        from {{ ref('hospital_daily_summary') }}

        union all

        select 'lab_test_trends' as model_name, sum(total_tests) as total
        from {{ ref('lab_test_trends') }}

    )

select g.model_name, g.total as gold_total, s.total as silver_total

from gold_totals g
cross join silver_total s

where not (g.total <=> s.total)
