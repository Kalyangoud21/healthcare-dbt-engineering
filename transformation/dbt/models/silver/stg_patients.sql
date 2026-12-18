
WITH source_data AS (

    SELECT *
    FROM {{ source('bronze', 'patients') }}

),

standardized AS (

    SELECT
        CAST(subject_id AS NUMBER(10,0)) AS patient_id,

        CASE
            WHEN UPPER(TRIM(gender)) = 'M' THEN 'Male'
            WHEN UPPER(TRIM(gender)) = 'F' THEN 'Female'
            ELSE 'Unknown'
        END AS gender,

        CAST(anchor_age AS INTEGER) AS anchor_age,

        CAST(anchor_year AS INTEGER) AS anchor_year,

        TRIM(anchor_year_group) AS anchor_year_group,

        TRY_TO_NUMBER(
            TRIM(SPLIT_PART(anchor_year_group, '-', 1))
        )::INTEGER AS reference_year_start,

        TRY_TO_NUMBER(
            TRIM(SPLIT_PART(anchor_year_group, '-', 2))
        )::INTEGER AS reference_year_end,

        CAST(dod AS DATE) AS date_of_death,

        -- Ingestion audit metadata
        file_id,
        batch_id,
        glue_job_run_id,
        source_file,
        load_type,
        ingestion_timestamp

    FROM source_data

    WHERE subject_id IS NOT NULL

),

derived_attributes AS (

    SELECT
        *,

        CASE
            WHEN reference_year_start <= reference_year_end
            THEN FLOOR(
                (reference_year_start + reference_year_end) / 2
            )::INTEGER
            ELSE NULL
        END AS estimated_reference_year

    FROM standardized

),

deduplicated AS (

    SELECT *

    FROM derived_attributes

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY patient_id
        ORDER BY
            ingestion_timestamp DESC,
            batch_id DESC,
            file_id DESC
    ) = 1

)

SELECT
    patient_id,
    gender,
    anchor_age,
    anchor_year,
    anchor_year_group,
    reference_year_start,
    reference_year_end,
    estimated_reference_year,
    date_of_death,

    -- Ingestion audit metadata
    file_id,
    batch_id,
    glue_job_run_id,
    source_file,
    load_type,
    ingestion_timestamp

FROM deduplicated
