
-- =====================================================
-- Project: Healthcare Data Engineering Modernization
-- File: 05_role_privileges.sql
-- Purpose: Configure resource-level access permissions
-- =====================================================

USE ROLE SECURITYADMIN;

-- =====================================================
-- 1. WAREHOUSE PERMISSIONS
-- =====================================================

-- Development warehouse

GRANT USAGE ON WAREHOUSE DEV_WH
    TO ROLE GLUE_DEV_ROLE;

GRANT USAGE ON WAREHOUSE DEV_WH
    TO ROLE DBT_DEV_ROLE;

-- QA warehouse

GRANT USAGE ON WAREHOUSE QA_WH
    TO ROLE DBT_QA_ROLE;

-- Production warehouse

GRANT USAGE ON WAREHOUSE PROD_WH
    TO ROLE GLUE_PROD_ROLE;

GRANT USAGE ON WAREHOUSE PROD_WH
    TO ROLE DBT_PROD_ROLE;

GRANT USAGE ON WAREHOUSE PROD_WH
    TO ROLE BI_READONLY_ROLE;

-- =====================================================
-- WAREHOUSE PERMISSION VALIDATION
-- =====================================================

SHOW GRANTS ON WAREHOUSE DEV_WH;

SHOW GRANTS ON WAREHOUSE QA_WH;

SHOW GRANTS ON WAREHOUSE PROD_WH;


-- =====================================================
-- 2. DATABASE PERMISSIONS
-- =====================================================

USE ROLE SECURITYADMIN;

-- Development database

GRANT USAGE ON DATABASE HEALTHCARE_DEV
    TO ROLE GLUE_DEV_ROLE;

GRANT USAGE ON DATABASE HEALTHCARE_DEV
    TO ROLE DBT_DEV_ROLE;

-- QA database

GRANT USAGE ON DATABASE HEALTHCARE_QA
    TO ROLE DBT_QA_ROLE;

-- Production database

GRANT USAGE ON DATABASE HEALTHCARE_PROD
    TO ROLE GLUE_PROD_ROLE;

GRANT USAGE ON DATABASE HEALTHCARE_PROD
    TO ROLE DBT_PROD_ROLE;

GRANT USAGE ON DATABASE HEALTHCARE_PROD
    TO ROLE BI_READONLY_ROLE;

-- =====================================================
-- DATABASE PERMISSION VALIDATION
-- =====================================================

SHOW GRANTS ON DATABASE HEALTHCARE_DEV;

SHOW GRANTS ON DATABASE HEALTHCARE_QA;

SHOW GRANTS ON DATABASE HEALTHCARE_PROD;
