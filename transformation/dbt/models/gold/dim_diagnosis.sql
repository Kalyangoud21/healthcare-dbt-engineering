{{ config(
    materialized="table", 
    alias="DIM_DIAGNOSIS")
     }}

with diagnosis as (

    select *
    from {{ ref("stg_d_icd_diagnoses") }}

),

final as (

    select
        icd_code,

        icd_version,
        diagnosis_description,

        hash(icd_code, icd_version) as dimdiagnosisid,

        case
            when icd_version = 9 then 'ICD-9'
            when icd_version = 10 then 'ICD-10'
            else 'Unknown'
        end as icd_version_description

    from diagnosis

)

select *
from final
