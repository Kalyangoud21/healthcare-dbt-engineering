{{ config(materialized="table", alias="DIM_PATIENT") }}

with
patient_history as (select * from {{ ref("patient_snapshot") }}),

final as (

    select
        hash(dbt_scd_id) as dimpatientid,
        patient_id,
        gender,
        anchor_age,
        anchor_year,
        anchor_year_group,
        date_of_death,

        dbt_valid_from as effective_start_timestamp,

        dbt_valid_to as effective_end_timestamp,
        date_of_death is not null as is_deceased,
        dbt_valid_to is null as is_current
    from patient_history

)

select *
from final
