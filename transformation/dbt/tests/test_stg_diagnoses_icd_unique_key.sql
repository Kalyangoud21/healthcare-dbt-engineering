
SELECT
    patient_id,
    admission_id,
    seq_num,
    COUNT(*) AS record_count

FROM {{ ref('stg_diagnoses_icd') }}

GROUP BY
    patient_id,
    admission_id,
    seq_num

HAVING COUNT(*) > 1
