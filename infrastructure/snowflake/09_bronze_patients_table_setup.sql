
-- ============================================================
-- Healthcare Data Engineering
-- Module 3.9.2: Bronze Patients Target Table
-- Environment: DEV
-- ============================================================

USE ROLE SYSADMIN;
USE WAREHOUSE DEV_WH;
USE DATABASE HEALTHCARE_DEV;
USE SCHEMA BRONZE;


-- ============================================================
-- Create Bronze target
-- ============================================================

CREATE TABLE IF NOT EXISTS HEALTHCARE_DEV.BRONZE.PATIENTS_RAW
(
    -- Source business columns

    SUBJECT_ID          NUMBER(10,0) NOT NULL,
    GENDER              VARCHAR(10),
    ANCHOR_AGE          NUMBER(3,0),
    ANCHOR_YEAR         NUMBER(4,0),
    ANCHOR_YEAR_GROUP   VARCHAR(20),
    DOD                 DATE,

    -- Technical ingestion metadata

    FILE_ID             VARCHAR(64) NOT NULL,
    BATCH_ID            VARCHAR(100) NOT NULL,
    GLUE_JOB_RUN_ID     VARCHAR(200) NOT NULL,
    SOURCE_FILE         VARCHAR(2048) NOT NULL,
    LOAD_TYPE           VARCHAR(20) NOT NULL,
    INGESTION_TIMESTAMP TIMESTAMP_NTZ(6) NOT NULL
)
COMMENT = 'Append-only Bronze patient ingestion history supporting metadata-driven full and incremental loads. Timestamps stored in UTC.';


-- ============================================================
-- Validate target table
-- ============================================================

SHOW TABLES LIKE 'PATIENTS_RAW'
IN SCHEMA HEALTHCARE_DEV.BRONZE;

DESC TABLE HEALTHCARE_DEV.BRONZE.PATIENTS_RAW;

SHOW GRANTS ON TABLE
    HEALTHCARE_DEV.BRONZE.PATIENTS_RAW;

SELECT COUNT(*) AS RECORD_COUNT
FROM HEALTHCARE_DEV.BRONZE.PATIENTS_RAW;
