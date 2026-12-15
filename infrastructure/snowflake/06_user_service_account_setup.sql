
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


-- =====================================================
-- 2. AWS GLUE SERVICE ACCOUNTS
-- =====================================================

USE ROLE SECURITYADMIN;

-- =====================================================
-- 2.1 DEVELOPMENT SERVICE ACCOUNT
-- =====================================================

CREATE USER IF NOT EXISTS SVC_GLUE_DEV
    TYPE = SERVICE
    LOGIN_NAME = 'SVC_GLUE_DEV'
    DISPLAY_NAME = 'AWS Glue Development Service Account'
    DEFAULT_ROLE = GLUE_DEV_ROLE
    DEFAULT_WAREHOUSE = DEV_WH
    DEFAULT_NAMESPACE = 'HEALTHCARE_DEV.BRONZE'
    DEFAULT_SECONDARY_ROLES = ()
    COMMENT = 'Service identity for AWS Glue development ingestion pipelines';

-- Assign development ingestion role

GRANT ROLE GLUE_DEV_ROLE
TO USER SVC_GLUE_DEV;


-- =====================================================
-- 2.2 PRODUCTION SERVICE ACCOUNT
-- =====================================================

CREATE USER IF NOT EXISTS SVC_GLUE_PROD
    TYPE = SERVICE
    LOGIN_NAME = 'SVC_GLUE_PROD'
    DISPLAY_NAME = 'AWS Glue Production Service Account'
    DEFAULT_ROLE = GLUE_PROD_ROLE
    DEFAULT_WAREHOUSE = PROD_WH
    DEFAULT_NAMESPACE = 'HEALTHCARE_PROD.BRONZE'
    DEFAULT_SECONDARY_ROLES = ()
    COMMENT = 'Service identity for AWS Glue production ingestion pipelines';

-- Assign production ingestion role

GRANT ROLE GLUE_PROD_ROLE
TO USER SVC_GLUE_PROD;


-- =====================================================
-- AWS GLUE SERVICE ACCOUNT VALIDATION
-- =====================================================

SHOW USERS LIKE 'SVC_GLUE_%';

SHOW GRANTS TO USER SVC_GLUE_DEV;

SHOW GRANTS TO USER SVC_GLUE_PROD;

DESC USER SVC_GLUE_DEV;

DESC USER SVC_GLUE_PROD;

-- =====================================================
-- 3. DBT SERVICE ACCOUNTS
-- =====================================================

USE ROLE SECURITYADMIN;

-- =====================================================
-- 3.1 DEVELOPMENT SERVICE ACCOUNT
-- =====================================================

CREATE USER IF NOT EXISTS SVC_DBT_DEV
    TYPE = SERVICE
    LOGIN_NAME = 'SVC_DBT_DEV'
    DISPLAY_NAME = 'dbt Development Service Account'
    DEFAULT_ROLE = DBT_DEV_ROLE
    DEFAULT_WAREHOUSE = DEV_WH
    DEFAULT_NAMESPACE = 'HEALTHCARE_DEV.SILVER'
    DEFAULT_SECONDARY_ROLES = ()
    COMMENT = 'Service identity for dbt development transformations';

GRANT ROLE DBT_DEV_ROLE
TO USER SVC_DBT_DEV;


-- =====================================================
-- 3.2 QA SERVICE ACCOUNT
-- =====================================================

CREATE USER IF NOT EXISTS SVC_DBT_QA
    TYPE = SERVICE
    LOGIN_NAME = 'SVC_DBT_QA'
    DISPLAY_NAME = 'dbt QA Service Account'
    DEFAULT_ROLE = DBT_QA_ROLE
    DEFAULT_WAREHOUSE = QA_WH
    DEFAULT_NAMESPACE = 'HEALTHCARE_QA.SILVER'
    DEFAULT_SECONDARY_ROLES = ()
    COMMENT = 'Service identity for dbt QA transformations and integration testing';

GRANT ROLE DBT_QA_ROLE
TO USER SVC_DBT_QA;


-- =====================================================
-- 3.3 PRODUCTION SERVICE ACCOUNT
-- =====================================================

CREATE USER IF NOT EXISTS SVC_DBT_PROD
    TYPE = SERVICE
    LOGIN_NAME = 'SVC_DBT_PROD'
    DISPLAY_NAME = 'dbt Production Service Account'
    DEFAULT_ROLE = DBT_PROD_ROLE
    DEFAULT_WAREHOUSE = PROD_WH
    DEFAULT_NAMESPACE = 'HEALTHCARE_PROD.SILVER'
    DEFAULT_SECONDARY_ROLES = ()
    COMMENT = 'Service identity for dbt production transformations';

GRANT ROLE DBT_PROD_ROLE
TO USER SVC_DBT_PROD;


-- =====================================================
-- DBT SERVICE ACCOUNT VALIDATION
-- =====================================================

SHOW USERS LIKE 'SVC_DBT_%';

SHOW GRANTS TO USER SVC_DBT_DEV;

SHOW GRANTS TO USER SVC_DBT_QA;

SHOW GRANTS TO USER SVC_DBT_PROD;

DESC USER SVC_DBT_DEV;

DESC USER SVC_DBT_QA;

DESC USER SVC_DBT_PROD;

-- =====================================================
-- 4. POWER BI SERVICE ACCOUNT
-- =====================================================

USE ROLE SECURITYADMIN;

-- =====================================================
-- 4.1 PRODUCTION REPORTING SERVICE ACCOUNT
-- =====================================================

CREATE USER IF NOT EXISTS SVC_POWERBI_PROD
    TYPE = SERVICE
    LOGIN_NAME = 'SVC_POWERBI_PROD'
    DISPLAY_NAME = 'Power BI Production Service Account'
    DEFAULT_ROLE = BI_READONLY_ROLE
    DEFAULT_WAREHOUSE = PROD_WH
    DEFAULT_NAMESPACE = 'HEALTHCARE_PROD.GOLD'
    DEFAULT_SECONDARY_ROLES = ()
    COMMENT = 'Service identity for production Power BI reporting and analytics';

-- Assign read-only reporting role

GRANT ROLE BI_READONLY_ROLE
TO USER SVC_POWERBI_PROD;


-- =====================================================
-- POWER BI SERVICE ACCOUNT VALIDATION
-- =====================================================

SHOW USERS LIKE 'SVC_POWERBI_PROD';

SHOW GRANTS TO USER SVC_POWERBI_PROD;

SHOW GRANTS OF ROLE BI_READONLY_ROLE;

DESC USER SVC_POWERBI_PROD;
