{{
    config(
        materialized="incremental",
        alias="FACT_ADMISSIONS",
        incremental_strategy="merge",
        unique_key="factadmissionid",
        on_schema_change="fail"
    )
}}

with admissions as (

    select *
    from {{ ref("stg_admissions") }}

    {% if is_incremental() %}

        where ingestion_timestamp >= (
            select
                coalesce(
                    max(ingestion_timestamp),
                    '1900-01-01'::timestamp_ntz
                )
            from {{ this }}
        )

    {% endif %}

),

patients as (

    select
        dimpatientid,
        patient_id
    from {{ ref("dim_patient") }}
    where is_current = true

),

dates as (

    select
        dimdateid,
        full_date
    from {{ ref("dim_date") }}

),

final as (

    select
        p.dimpatientid,

        ad.dimdateid as admissiondateid,

        dd.dimdateid as dischargedateid,
        dt.dimdateid as deathdateid,
        a.admission_type,

        a.admission_location,
        a.discharge_location,
        a.insurance,
        1 as admission_count,

        a.hospital_expire_flag,

        a.ingestion_timestamp,

        a.batch_id,

        a.file_id,
        hash(a.admission_id) as factadmissionid,
        datediff(
            second,
            a.admission_timestamp,
            a.discharge_timestamp
        ) / 86400.0 as length_of_stay_days

    from admissions as a

    left join patients as p
        on a.patient_id = p.patient_id

    left join dates as ad
        on a.admission_timestamp::date = ad.full_date

    left join dates as dd
        on a.discharge_timestamp::date = dd.full_date

    left join dates as dt
        on a.death_timestamp::date = dt.full_date

)

select *
from final
