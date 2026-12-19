
SELECT
    d.patient_id,
    d.admission_id,
    d.seq_num

FROM {{ ref('stg_diagnoses_icd') }} d

LEFT JOIN {{ ref('stg_admissions') }} a
    ON d.patient_id = a.patient_id
    AND d.admission_id = a.admission_id

WHERE a.admission_id IS NULL
