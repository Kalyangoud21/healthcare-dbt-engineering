
-- =====================================================
-- Healthcare Data Engineering Project
-- RBAC Test Data Setup
--
-- Purpose:
-- Create synthetic Bronze test objects for validating
-- dbt DEV service account permissions.
--
-- Environment: DEV only
-- Data classification: Synthetic test data
-- =====================================================

USE ROLE SYSADMIN;

USE SECONDARY ROLES NONE;

USE WAREHOUSE DEV_WH;

USE DATABASE HEALTHCARE_DEV;

USE SCHEMA BRONZE;


-- =====================================================
-- 1. Create synthetic patient test table
-- =====================================================

CREATE TABLE HEALTHCARE_DEV.BRONZE.RBAC_TEST_PATIENTS (
    PATIENT_ID NUMBER(10,0) NOT NULL,
    FIRST_NAME VARCHAR(100),
    LAST_NAME VARCHAR(100),
    GENDER VARCHAR(20),
    DATE_OF_BIRTH DATE,
    STATE VARCHAR(50),
    INGESTION_TIMESTAMP TIMESTAMP_NTZ
        DEFAULT CURRENT_TIMESTAMP()
)
COMMENT = 'Synthetic patient records for RBAC validation';


-- =====================================================
-- 2. Insert synthetic patient records
-- =====================================================

INSERT INTO HEALTHCARE_DEV.BRONZE.RBAC_TEST_PATIENTS (
    PATIENT_ID,
    FIRST_NAME,
    LAST_NAME,
    GENDER,
    DATE_OF_BIRTH,
    STATE
)
VALUES
    (1001, 'John', 'Test', 'M', '1985-04-15', 'FL'),
    (1002, 'Mary', 'Test', 'F', '1990-07-20', 'TX'),
    (1003, 'David', 'Test', 'M', '1978-11-10', 'CA'),
    (1004, 'Sarah', 'Test', 'F', '1995-02-25', 'NY'),
    (1005, 'James', 'Test', 'M', '1988-09-12', 'FL');


-- =====================================================
-- 3. Create Bronze test view
-- =====================================================

CREATE VIEW HEALTHCARE_DEV.BRONZE.RBAC_TEST_PATIENTS_VW
AS
SELECT
    PATIENT_ID,
    FIRST_NAME,
    LAST_NAME,
    GENDER,
    STATE
FROM HEALTHCARE_DEV.BRONZE.RBAC_TEST_PATIENTS;


-- =====================================================
-- 4. Validate test data
-- =====================================================

SELECT *
FROM HEALTHCARE_DEV.BRONZE.RBAC_TEST_PATIENTS
ORDER BY PATIENT_ID;

SELECT COUNT(*) AS RECORD_COUNT
FROM HEALTHCARE_DEV.BRONZE.RBAC_TEST_PATIENTS;

SELECT *
FROM HEALTHCARE_DEV.BRONZE.RBAC_TEST_PATIENTS_VW
ORDER BY PATIENT_ID;


-- =====================================================
-- 5. Validate object privileges
-- =====================================================

SHOW GRANTS ON TABLE
    HEALTHCARE_DEV.BRONZE.RBAC_TEST_PATIENTS;

SHOW GRANTS ON VIEW
    HEALTHCARE_DEV.BRONZE.RBAC_TEST_PATIENTS_VW;
