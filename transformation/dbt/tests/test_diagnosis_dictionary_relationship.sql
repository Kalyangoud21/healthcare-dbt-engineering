
SELECT
    d.patient_id,
    d.admission_id,
    d.seq_num,
    d.icd_code,
    d.icd_version

FROM {{ ref('stg_diagnoses_icd') }} d

LEFT JOIN {{ ref('stg_d_icd_diagnoses') }} r
    ON d.icd_code = r.icd_code
    AND d.icd_version = r.icd_version

WHERE r.icd_code IS NULL
