select test_name, year, month, count(*) as row_count

from {{ ref('lab_test_trends') }}

group by test_name, year, month

having count(*) > 1
