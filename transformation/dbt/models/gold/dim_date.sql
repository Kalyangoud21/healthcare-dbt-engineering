{{ config(
    materialized="table", 
    alias="DIM_DATE")
    }}

with date_boundaries as (

    select
        date_trunc(
            'year',
            min(admission_timestamp)
        )::date as start_date,

        last_day(
            greatest(
                max(admission_timestamp),
                coalesce(
                    max(discharge_timestamp),
                    max(admission_timestamp)
                )
            ),
            'year'
        )::date as end_date

    from {{ ref("stg_admissions") }}

),

numbers as (

    select row_number() over (order by seq4()) - 1 as day_offset
    from table(generator(rowcount => 100000))

),

calendar as (

    select
        dateadd(
            day,
            n.day_offset,
            d.start_date
        )::date as full_date

    from numbers as n
    cross join date_boundaries as d

    where n.day_offset <= datediff(
        day,
        d.start_date,
        d.end_date
    )

),

final as (

    select
        to_number(
            to_char(full_date, 'YYYYMMDD')
        )::number(8, 0) as dimdateid,

        full_date,

        year(full_date) as calendar_year,
        quarter(full_date) as calendar_quarter,
        month(full_date) as calendar_month,
        monthname(full_date) as month_name,

        day(full_date) as day_of_month,
        dayofweekiso(full_date) as day_of_week,
        dayname(full_date) as day_name,

        weekiso(full_date) as week_of_year,
        yearofweekiso(full_date) as iso_week_year,

        dayofweekiso(full_date) in (6, 7)
            as is_weekend,

        full_date = last_day(full_date, 'month')
            as is_month_end,

        full_date = last_day(full_date, 'quarter')
            as is_quarter_end,

        full_date = last_day(full_date, 'year')
            as is_year_end

    from calendar

)

select *
from final
