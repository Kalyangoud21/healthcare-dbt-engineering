select
    hash(
        patient_id,
        admission_id,
        seq_num
    ) as factdiagnosisid,

    count(*) as record_count

from {{ ref("stg_diagnoses_icd") }}

group by 1

having count(*) > 1
