SELECT
    patient_id,
    COUNT_IF(is_current) AS current_record_count

FROM {{ ref('dim_patient') }}

GROUP BY patient_id

HAVING COALESCE(COUNT_IF(is_current), 0) <> 1
