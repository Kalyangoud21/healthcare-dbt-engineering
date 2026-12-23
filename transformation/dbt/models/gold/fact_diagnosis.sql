{{
    config(
        materialized="incremental",
        alias="FACT_DIAGNOSIS",
        incremental_strategy="merge",
        unique_key="factdiagnosisid",
        on_schema_change="fail"
    )
}}

with diagnoses as (

    select *
    from {{ ref("stg_diagnoses_icd") }}

),

admissions as (

    select
        factadmissionid,
        dimpatientid,
        admissiondateid,
        dischargedateid,
        ingestion_timestamp
    from {{ ref("fact_admissions") }}

),

diagnosis_dimension as (

    select
        dimdiagnosisid,
        icd_code,
        icd_version
    from {{ ref("dim_diagnosis") }}

),

final as (

    select
        a.dimpatientid,

        dd.dimdiagnosisid,

        a.admissiondateid,
        a.dischargedateid,

        d.seq_num as diagnosis_sequence,
        1 as diagnosis_count,

        d.batch_id,

        d.file_id,

        hash(
            d.patient_id,
            d.admission_id,
            d.seq_num
        ) as factdiagnosisid,

        hash(d.admission_id) as factadmissionid,

        d.seq_num = 1 as is_primary_diagnosis,
        greatest(
            d.ingestion_timestamp,
            coalesce(
                a.ingestion_timestamp,
                d.ingestion_timestamp
            )
        ) as ingestion_timestamp

    from diagnoses as d

    left join admissions as a
        on hash(d.admission_id) = a.factadmissionid

    left join diagnosis_dimension as dd
        on
            d.icd_code = dd.icd_code
            and d.icd_version = dd.icd_version

)

select *
from final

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
