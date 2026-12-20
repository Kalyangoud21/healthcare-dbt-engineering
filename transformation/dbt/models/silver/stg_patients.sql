{{ config(materialized="view", alias="PATIENTS") }}

with
source_data as (select * from {{ source("bronze", "patients") }}),

standardized as (

    select
        cast(subject_id as number(10, 0)) as patient_id,

        cast(anchor_age as integer) as anchor_age,

        cast(anchor_year as integer) as anchor_year,

        cast(dod as date) as date_of_death,

        file_id,

        batch_id,

        glue_job_run_id,

        source_file,

        -- Ingestion audit metadata
        load_type,
        ingestion_timestamp,
        case
            when upper(trim(gender)) = 'M'
                then 'Male'
            when upper(trim(gender)) = 'F'
                then 'Female'
            else 'Unknown'
        end as gender,
        trim(anchor_year_group) as anchor_year_group,
        cast (try_to_number(
            trim(split_part(anchor_year_group, '-', 1))
        ) as integer)
            as reference_year_start,
        cast (try_to_number(
            trim(split_part(anchor_year_group, '-', 2))
        ) as integer)
            as reference_year_end

    from source_data

    where subject_id is not null

),

derived_attributes as (

    select
        *,

        case
            when reference_year_start <= reference_year_end
                then
                    cast (floor(
                        (reference_year_start + reference_year_end) / 2
                    ) as integer)
        end as estimated_reference_year

    from standardized

),

deduplicated as (

    select *

    from derived_attributes

    qualify
        row_number()
            over (
                partition by patient_id
                order by ingestion_timestamp desc, batch_id desc, file_id desc
            )
        = 1

)

select
    patient_id,
    gender,
    anchor_age,
    anchor_year,
    anchor_year_group,
    reference_year_start,
    reference_year_end,
    estimated_reference_year,
    date_of_death,

    -- Ingestion audit metadata
    file_id,
    batch_id,
    glue_job_run_id,
    source_file,
    load_type,
    ingestion_timestamp

from deduplicated
