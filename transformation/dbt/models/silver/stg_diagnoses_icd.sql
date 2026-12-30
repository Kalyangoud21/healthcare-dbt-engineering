{{
    config(
        alias='DIAGNOSES_ICD',
        materialized='incremental',
        incremental_strategy='merge',
        unique_key=['patient_id', 'admission_id', 'seq_num'],
        on_schema_change='fail'
    )
}}

WITH source_data AS (

    SELECT *
    FROM {{ source('bronze', 'diagnoses_icd') }}

    {% if is_incremental() %}

        WHERE ingestion_timestamp >= (
            SELECT
                COALESCE(
                    MAX(ingestion_timestamp),
                    '1900-01-01'::TIMESTAMP_NTZ
                )
            FROM {{ this }}
        )

    {% endif %}

),

standardized AS (

    SELECT
        file_id,
        batch_id,
        glue_job_run_id,

        source_file,
        load_type,

        ingestion_timestamp,
        subject_id::NUMBER(10, 0) AS patient_id,
        hadm_id::NUMBER(10, 0) AS admission_id,
        seq_num::INTEGER AS seq_num,
        UPPER(TRIM(icd_code)) AS icd_code,
        icd_version::INTEGER AS icd_version

    FROM source_data

    WHERE
        subject_id IS NOT NULL
        AND hadm_id IS NOT NULL
        AND seq_num IS NOT NULL

),

deduplicated AS (

    SELECT *
    FROM standardized

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY patient_id, admission_id, seq_num
        ORDER BY
            ingestion_timestamp DESC,
            batch_id DESC,
            file_id DESC
    ) = 1

)

SELECT *
FROM deduplicated
