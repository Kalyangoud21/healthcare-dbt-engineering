{{
    config(
        alias="ADMISSIONS",
        materialized="incremental",
        incremental_strategy="merge",
        unique_key="admission_id",
        on_schema_change="fail",
    )
}}

with
source_data as (

    select *
    from {{ source("bronze", "admissions") }}

    {% if is_incremental() %}

        where
            ingestion_timestamp >= (
                select
                    coalesce(
                        max(ingestion_timestamp), '1900-01-01'::timestamp_ntz
                    )
                from {{ this }}
            )

    {% endif %}

),

standardized as (

    select
        file_id,
        batch_id,

        glue_job_run_id,
        source_file,
        load_type,

        ingestion_timestamp,
        subject_id::number(10, 0) as patient_id,
        hadm_id::number(10, 0) as admission_id,
        admittime::timestamp_ntz as admission_timestamp,

        dischtime::timestamp_ntz as discharge_timestamp,
        deathtime::timestamp_ntz as death_timestamp,
        upper(trim(admission_type)) as admission_type,
        trim(admit_provider_id) as admitting_provider_id,

        upper(trim(admission_location)) as admission_location,
        upper(trim(discharge_location)) as discharge_location,

        trim(insurance) as insurance,

        trim(language) as language,
        trim(marital_status) as marital_status,
        trim(race) as race,
        edregtime::timestamp_ntz as ed_registration_timestamp,
        edouttime::timestamp_ntz as ed_departure_timestamp,
        hospital_expire_flag::integer as hospital_expire_flag

    from source_data

    where subject_id is not null and hadm_id is not null

),

deduplicated as (

    select *
    from standardized

    qualify
        row_number()
            over (
                partition by admission_id
                order by ingestion_timestamp desc, batch_id desc, file_id desc
            )
        = 1

)

select *
from deduplicated
