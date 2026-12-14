select hospital_id, test_date, count(*) as row_count

from {{ ref('hospital_daily_summary') }}

group by hospital_id, test_date

having count(*) > 1
