
-- ============================================================
-- Healthcare Data Engineering
-- Module 3.9.1: Patients Ingestion Configuration
-- Environment: DEV
-- ============================================================

USE ROLE DATA_ENGINEER_DEV_ROLE;
USE SECONDARY ROLES NONE;
USE WAREHOUSE DEV_WH;
USE DATABASE HEALTHCARE_DEV;
USE SCHEMA CONTROL;


-- ============================================================
-- Register metadata configuration
-- ============================================================

MERGE INTO HEALTHCARE_DEV.CONTROL.INGESTION_CONFIG AS T
USING
(
    SELECT
        'MIMIC-IV' AS SOURCE_SYSTEM,
        'patients' AS SOURCE_ENTITY,

        's3://healthcare-de-dev-kalyan-2026/landing/mimic_iv/v2.2/hosp/patients.csv.gz'
            AS FULL_LOAD_PATH,

        's3://healthcare-de-dev-kalyan-2026/landing/incremental/patients/'
            AS INCREMENTAL_LOAD_PATH,

        'CSV' AS FILE_FORMAT,
        'GZIP' AS COMPRESSION_TYPE,
        TRUE AS HAS_HEADER,
        ',' AS FIELD_DELIMITER,

        'HEALTHCARE_DEV' AS TARGET_DATABASE,
        'BRONZE' AS TARGET_SCHEMA,
        'PATIENTS_RAW' AS TARGET_TABLE,

        'FULL' AS DEFAULT_LOAD_TYPE,
        'APPEND' AS WRITE_MODE,

        PARSE_JSON('[
            {
                "ordinal": 1,
                "source_column": "subject_id",
                "target_column": "SUBJECT_ID",
                "spark_type": "integer",
                "nullable": false
            },
            {
                "ordinal": 2,
                "source_column": "gender",
                "target_column": "GENDER",
                "spark_type": "string",
                "nullable": true
            },
            {
                "ordinal": 3,
                "source_column": "anchor_age",
                "target_column": "ANCHOR_AGE",
                "spark_type": "integer",
                "nullable": true
            },
            {
                "ordinal": 4,
                "source_column": "anchor_year",
                "target_column": "ANCHOR_YEAR",
                "spark_type": "integer",
                "nullable": true
            },
            {
                "ordinal": 5,
                "source_column": "anchor_year_group",
                "target_column": "ANCHOR_YEAR_GROUP",
                "spark_type": "string",
                "nullable": true
            },
            {
                "ordinal": 6,
                "source_column": "dod",
                "target_column": "DOD",
                "spark_type": "date",
                "nullable": true
            }
        ]') AS COLUMN_MAPPING,

        PARSE_JSON('["subject_id"]') AS BUSINESS_KEYS,

        100 AS EXPECTED_FULL_COUNT,
        TRUE AS VALIDATE_NULL_KEYS,
        TRUE AS VALIDATE_DUPLICATE_KEYS,
        1 AS EXECUTION_PRIORITY,
        TRUE AS IS_ENABLED

) AS S

ON  T.SOURCE_SYSTEM = S.SOURCE_SYSTEM
AND T.SOURCE_ENTITY = S.SOURCE_ENTITY

WHEN MATCHED THEN
    UPDATE SET
        T.FULL_LOAD_PATH = S.FULL_LOAD_PATH,
        T.INCREMENTAL_LOAD_PATH = S.INCREMENTAL_LOAD_PATH,
        T.FILE_FORMAT = S.FILE_FORMAT,
        T.COMPRESSION_TYPE = S.COMPRESSION_TYPE,
        T.HAS_HEADER = S.HAS_HEADER,
        T.FIELD_DELIMITER = S.FIELD_DELIMITER,
        T.TARGET_DATABASE = S.TARGET_DATABASE,
        T.TARGET_SCHEMA = S.TARGET_SCHEMA,
        T.TARGET_TABLE = S.TARGET_TABLE,
        T.DEFAULT_LOAD_TYPE = S.DEFAULT_LOAD_TYPE,
        T.WRITE_MODE = S.WRITE_MODE,
        T.COLUMN_MAPPING = S.COLUMN_MAPPING,
        T.BUSINESS_KEYS = S.BUSINESS_KEYS,
        T.EXPECTED_FULL_COUNT = S.EXPECTED_FULL_COUNT,
        T.VALIDATE_NULL_KEYS = S.VALIDATE_NULL_KEYS,
        T.VALIDATE_DUPLICATE_KEYS = S.VALIDATE_DUPLICATE_KEYS,
        T.EXECUTION_PRIORITY = S.EXECUTION_PRIORITY,
        T.IS_ENABLED = S.IS_ENABLED,
        T.UPDATED_TIMESTAMP = CURRENT_TIMESTAMP()

WHEN NOT MATCHED THEN
    INSERT
    (
        SOURCE_SYSTEM,
        SOURCE_ENTITY,
        FULL_LOAD_PATH,
        INCREMENTAL_LOAD_PATH,
        FILE_FORMAT,
        COMPRESSION_TYPE,
        HAS_HEADER,
        FIELD_DELIMITER,
        TARGET_DATABASE,
        TARGET_SCHEMA,
        TARGET_TABLE,
        DEFAULT_LOAD_TYPE,
        WRITE_MODE,
        COLUMN_MAPPING,
        BUSINESS_KEYS,
        EXPECTED_FULL_COUNT,
        VALIDATE_NULL_KEYS,
        VALIDATE_DUPLICATE_KEYS,
        EXECUTION_PRIORITY,
        IS_ENABLED
    )
    VALUES
    (
        S.SOURCE_SYSTEM,
        S.SOURCE_ENTITY,
        S.FULL_LOAD_PATH,
        S.INCREMENTAL_LOAD_PATH,
        S.FILE_FORMAT,
        S.COMPRESSION_TYPE,
        S.HAS_HEADER,
        S.FIELD_DELIMITER,
        S.TARGET_DATABASE,
        S.TARGET_SCHEMA,
        S.TARGET_TABLE,
        S.DEFAULT_LOAD_TYPE,
        S.WRITE_MODE,
        S.COLUMN_MAPPING,
        S.BUSINESS_KEYS,
        S.EXPECTED_FULL_COUNT,
        S.VALIDATE_NULL_KEYS,
        S.VALIDATE_DUPLICATE_KEYS,
        S.EXECUTION_PRIORITY,
        S.IS_ENABLED
    );


-- ============================================================
-- Validate configuration
-- ============================================================

SELECT
    CONFIG_ID,
    SOURCE_SYSTEM,
    SOURCE_ENTITY,
    FULL_LOAD_PATH,
    INCREMENTAL_LOAD_PATH,
    TARGET_DATABASE,
    TARGET_SCHEMA,
    TARGET_TABLE,
    DEFAULT_LOAD_TYPE,
    WRITE_MODE,
    EXPECTED_FULL_COUNT,
    BUSINESS_KEYS,
    ARRAY_SIZE(COLUMN_MAPPING) AS MAPPED_COLUMN_COUNT,
    IS_ENABLED
FROM HEALTHCARE_DEV.CONTROL.INGESTION_CONFIG
WHERE SOURCE_SYSTEM = 'MIMIC-IV'
  AND SOURCE_ENTITY = 'patients';
