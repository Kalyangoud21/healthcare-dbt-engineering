
-- =====================================================
-- Project: Healthcare Data Engineering Modernization
-- File: 06_user_service_account_setup.sql
-- Purpose: Configure human users and service identities
-- =====================================================

USE ROLE SECURITYADMIN;

-- =====================================================
-- 1. HUMAN DEVELOPER IDENTITY
-- =====================================================

-- Identify current Snowflake user

SELECT
    CURRENT_USER() AS USER_NAME,
    CURRENT_ROLE() AS ACTIVE_ROLE,
    CURRENT_WAREHOUSE() AS ACTIVE_WAREHOUSE,
    CURRENT_DATABASE() AS ACTIVE_DATABASE,
    CURRENT_SCHEMA() AS ACTIVE_SCHEMA;

-- Review existing Snowflake users

SHOW USERS;

-- =====================================================
-- 1.1 HUMAN DEVELOPER ROLE ASSIGNMENT
-- =====================================================

USE ROLE SECURITYADMIN;

GRANT ROLE DATA_ENGINEER_DEV_ROLE
TO USER "kalyan.kalagotla";


-- =====================================================
-- HUMAN DEVELOPER ROLE ASSIGNMENT VALIDATION
-- =====================================================

SHOW GRANTS TO USER "kalyan.kalagotla";

SHOW GRANTS OF ROLE DATA_ENGINEER_DEV_ROLE;

USE ROLE DATA_ENGINEER_DEV_ROLE;

USE SECONDARY ROLES NONE;

USE WAREHOUSE DEV_WH;

USE DATABASE HEALTHCARE_DEV;

USE SCHEMA BRONZE;

SELECT
    CURRENT_USER() AS USER_NAME,
    CURRENT_ROLE() AS ACTIVE_ROLE,
    CURRENT_SECONDARY_ROLES() AS SECONDARY_ROLES,
    CURRENT_WAREHOUSE() AS ACTIVE_WAREHOUSE,
    CURRENT_DATABASE() AS ACTIVE_DATABASE,
    CURRENT_SCHEMA() AS ACTIVE_SCHEMA;