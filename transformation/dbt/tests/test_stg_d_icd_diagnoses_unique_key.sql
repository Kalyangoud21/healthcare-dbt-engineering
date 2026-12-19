
SELECT
    icd_code,
    icd_version,
    COUNT(*) AS record_count

FROM {{ ref('stg_d_icd_diagnoses') }}

GROUP BY
    icd_code,
    icd_version

HAVING COUNT(*) > 1
