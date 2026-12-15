
-- =====================================================
-- Project: Healthcare Data Engineering Modernization
-- Module: Snowflake RBAC
-- File: 04_role_setup.sql
-- Purpose: Create custom roles and role hierarchy
-- =====================================================

USE ROLE SECURITYADMIN;

-- 1. Project administration role

CREATE ROLE IF NOT EXISTS HEALTHCARE_ADMIN_ROLE
    COMMENT = 'Healthcare project administration';

-- 2. AWS Glue ingestion roles

CREATE ROLE IF NOT EXISTS GLUE_DEV_ROLE
    COMMENT = 'Development Bronze data ingestion';

CREATE ROLE IF NOT EXISTS GLUE_PROD_ROLE
    COMMENT = 'Production Bronze data ingestion';

-- 3. dbt transformation roles

CREATE ROLE IF NOT EXISTS DBT_DEV_ROLE
    COMMENT = 'Development dbt transformations';

CREATE ROLE IF NOT EXISTS DBT_QA_ROLE
    COMMENT = 'QA and automated CI transformations';

CREATE ROLE IF NOT EXISTS DBT_PROD_ROLE
    COMMENT = 'Production dbt transformations';

-- 4. Business intelligence role

CREATE ROLE IF NOT EXISTS BI_READONLY_ROLE
    COMMENT = 'Read-only production Gold analytics';

-- 5. Establish role hierarchy

GRANT ROLE GLUE_DEV_ROLE
    TO ROLE HEALTHCARE_ADMIN_ROLE;

GRANT ROLE GLUE_PROD_ROLE
    TO ROLE HEALTHCARE_ADMIN_ROLE;

GRANT ROLE DBT_DEV_ROLE
    TO ROLE HEALTHCARE_ADMIN_ROLE;

GRANT ROLE DBT_QA_ROLE
    TO ROLE HEALTHCARE_ADMIN_ROLE;

GRANT ROLE DBT_PROD_ROLE
    TO ROLE HEALTHCARE_ADMIN_ROLE;

GRANT ROLE BI_READONLY_ROLE
    TO ROLE HEALTHCARE_ADMIN_ROLE;

-- 6. Connect to system role hierarchy

GRANT ROLE HEALTHCARE_ADMIN_ROLE
    TO ROLE SYSADMIN;

-- 7. Validation

SHOW ROLES;

SHOW GRANTS TO ROLE HEALTHCARE_ADMIN_ROLE;

SHOW GRANTS OF ROLE HEALTHCARE_ADMIN_ROLE;

SHOW GRANTS OF ROLE DBT_DEV_ROLE;

-- =====================================================
-- HUMAN DATA ENGINEER DEVELOPMENT ROLE
-- =====================================================

USE ROLE SECURITYADMIN;

CREATE ROLE IF NOT EXISTS DATA_ENGINEER_DEV_ROLE
    COMMENT = 'Human data engineer role with development environment access';

-- Establish role hierarchy

GRANT ROLE DATA_ENGINEER_DEV_ROLE
TO ROLE HEALTHCARE_ADMIN_ROLE;

-- =====================================================
-- VALIDATION
-- =====================================================

SHOW ROLES LIKE 'DATA_ENGINEER_DEV_ROLE';

SHOW GRANTS OF ROLE DATA_ENGINEER_DEV_ROLE;


-- =====================================================
-- HUMAN DATA ENGINEER DEVELOPMENT ROLE
-- =====================================================

USE ROLE SECURITYADMIN;

CREATE ROLE IF NOT EXISTS DATA_ENGINEER_DEV_ROLE
    COMMENT = 'Human data engineer with development environment access';

-- Establish role hierarchy

GRANT ROLE DATA_ENGINEER_DEV_ROLE
TO ROLE HEALTHCARE_ADMIN_ROLE;

-- =====================================================
-- HUMAN DEVELOPER ROLE VALIDATION
-- =====================================================

SHOW ROLES LIKE 'DATA_ENGINEER_DEV_ROLE';

SHOW GRANTS OF ROLE DATA_ENGINEER_DEV_ROLE;

SHOW GRANTS TO ROLE HEALTHCARE_ADMIN_ROLE;
