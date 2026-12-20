{{
    config(
        alias='D_ICD_DIAGNOSES',
        materialized='view'
    )
}}

WITH source_data AS (

    SELECT *
    FROM {{ source('bronze', 'd_icd_diagnoses') }}

),

standardized AS (

    SELECT
        file_id,
        batch_id,
        glue_job_run_id,

        source_file,
        load_type,
        ingestion_timestamp,
        UPPER(TRIM(icd_code)) AS icd_code,
        CAST(icd_version AS INTEGER) AS icd_version,
        TRIM(long_title) AS diagnosis_description

    FROM source_data

    WHERE
        icd_code IS NOT NULL
        AND icd_version IS NOT NULL

),

deduplicated AS (

    SELECT *
    FROM standardized

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY icd_code, icd_version
        ORDER BY
            ingestion_timestamp DESC,
            batch_id DESC,
            file_id DESC
    ) = 1

)

SELECT *
FROM deduplicated
