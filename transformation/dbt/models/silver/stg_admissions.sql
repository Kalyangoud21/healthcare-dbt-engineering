
{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='admission_id',
        on_schema_change='fail'
    )
}}

WITH source_data AS (

    SELECT *
    FROM {{ source('bronze', 'admissions') }}

    {% if is_incremental() %}

        WHERE ingestion_timestamp >= (
            SELECT COALESCE(
                MAX(ingestion_timestamp),
                '1900-01-01'::TIMESTAMP_NTZ
            )
            FROM {{ this }}
        )

    {% endif %}

),

standardized AS (

    SELECT
        CAST(subject_id AS NUMBER(10,0)) AS patient_id,
        CAST(hadm_id AS NUMBER(10,0)) AS admission_id,

        CAST(admittime AS TIMESTAMP_NTZ) AS admission_timestamp,
        CAST(dischtime AS TIMESTAMP_NTZ) AS discharge_timestamp,
        CAST(deathtime AS TIMESTAMP_NTZ) AS death_timestamp,

        UPPER(TRIM(admission_type)) AS admission_type,
        TRIM(admit_provider_id) AS admitting_provider_id,
        UPPER(TRIM(admission_location)) AS admission_location,
        UPPER(TRIM(discharge_location)) AS discharge_location,

        TRIM(insurance) AS insurance,
        TRIM(language) AS language,
        TRIM(marital_status) AS marital_status,
        TRIM(race) AS race,

        CAST(edregtime AS TIMESTAMP_NTZ) AS ed_registration_timestamp,
        CAST(edouttime AS TIMESTAMP_NTZ) AS ed_departure_timestamp,

        CAST(hospital_expire_flag AS INTEGER) AS hospital_expire_flag,

        file_id,
        batch_id,
        glue_job_run_id,
        source_file,
        load_type,
        ingestion_timestamp

    FROM source_data

    WHERE subject_id IS NOT NULL
      AND hadm_id IS NOT NULL

),

deduplicated AS (

    SELECT *
    FROM standardized

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY admission_id
        ORDER BY
            ingestion_timestamp DESC,
            batch_id DESC,
            file_id DESC
    ) = 1

)

SELECT *
FROM deduplicated
