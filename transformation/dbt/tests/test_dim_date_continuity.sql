select
    min(full_date) as min_date,
    max(full_date) as max_date,
    count(*) as actual_days,
    datediff(
        day,
        min(full_date),
        max(full_date)
    ) + 1 as expected_days

from {{ ref("dim_date") }}

having
    count(*) = 0
    or count(*) <> datediff(
        day,
        min(full_date),
        max(full_date)
    ) + 1
