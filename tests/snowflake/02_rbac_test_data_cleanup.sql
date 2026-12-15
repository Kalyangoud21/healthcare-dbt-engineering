
-- =====================================================
-- Healthcare Data Engineering Project
-- RBAC Test Data Cleanup
--
-- Purpose:
-- Remove synthetic objects created during RBAC testing.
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
-- Section 1: Bronze test object cleanup
-- =====================================================

-- Drop dependent view first

DROP VIEW IF EXISTS
    HEALTHCARE_DEV.BRONZE.RBAC_TEST_PATIENTS_VW;


-- Drop synthetic source table

DROP TABLE IF EXISTS
    HEALTHCARE_DEV.BRONZE.RBAC_TEST_PATIENTS;


-- =====================================================
-- Section 2: Bronze cleanup validation
-- =====================================================

SHOW TABLES LIKE 'RBAC_TEST_PATIENTS'
IN SCHEMA HEALTHCARE_DEV.BRONZE;

SHOW VIEWS LIKE 'RBAC_TEST_PATIENTS_VW'
IN SCHEMA HEALTHCARE_DEV.BRONZE;


-- =====================================================
-- Section 3: Silver cleanup validation
-- =====================================================

SHOW TABLES LIKE 'RBAC_TEST_SILVER_PATIENTS'
IN SCHEMA HEALTHCARE_DEV.SILVER;

SHOW VIEWS LIKE 'RBAC_TEST_SILVER_PATIENTS_VW'
IN SCHEMA HEALTHCARE_DEV.SILVER;

SHOW TABLES LIKE 'RBAC_TEST_PATIENTS_CLEAN'
IN SCHEMA HEALTHCARE_DEV.SILVER;


-- =====================================================
-- Section 4: Gold cleanup validation
-- =====================================================

SHOW TABLES LIKE 'RBAC_TEST_GOLD_PATIENTS'
IN SCHEMA HEALTHCARE_DEV.GOLD;

SHOW VIEWS LIKE 'RBAC_TEST_GOLD_PATIENTS_VW'
IN SCHEMA HEALTHCARE_DEV.GOLD;

SHOW TABLES LIKE 'RBAC_TEST_PATIENT_SUMMARY'
IN SCHEMA HEALTHCARE_DEV.GOLD;


-- =====================================================
-- Section 5: Unauthorized object validation
-- =====================================================

SHOW TABLES LIKE 'RBAC_UNAUTHORIZED_TABLE'
IN SCHEMA HEALTHCARE_DEV.BRONZE;

SHOW VIEWS LIKE 'RBAC_UNAUTHORIZED_VIEW'
IN SCHEMA HEALTHCARE_DEV.BRONZE;
