
-- ============================================================
-- Project: Healthcare Data Engineering
-- Module: dbt Cloud Personal Development Environment
-- File: 08_dbt_cloud_development_setup.sql
-- ============================================================
--
-- Purpose:
--   1. Create a dedicated personal development identity.
--   2. Assign development-specific RBAC permissions.
--   3. Configure RSA key-pair authentication.
--   4. Create a personal dbt development schema.
--   5. Validate the development environment configuration.
--
-- Prerequisites:
--   Scripts 01 through 07 completed successfully.
--
-- Security:
--   Never commit private keys or passphrases.
--   Public key registration requires a separately generated key.
-- ============================================================


-- ============================================================
-- SECTION 1: CREATE PERSONAL DEVELOPMENT USER
-- ============================================================

USE ROLE SECURITYADMIN;

USE SECONDARY ROLES NONE;

CREATE USER IF NOT EXISTS KALYAN_DBT_DEV
    TYPE = PERSON
    LOGIN_NAME = 'KALYAN_DBT_DEV'
    DISPLAY_NAME = 'Kalyan - dbt Cloud Developer'
    DEFAULT_ROLE = DATA_ENGINEER_DEV_ROLE
    DEFAULT_WAREHOUSE = DEV_WH
    DEFAULT_NAMESPACE = 'HEALTHCARE_DEV.DBT_KALYAN'
    DEFAULT_SECONDARY_ROLES = ()
    COMMENT = 'Dedicated personal dbt Cloud development identity';


-- ============================================================
-- SECTION 2: ASSIGN DEVELOPMENT ROLE
-- ============================================================

GRANT ROLE DATA_ENGINEER_DEV_ROLE
    TO USER KALYAN_DBT_DEV;

SHOW GRANTS TO USER KALYAN_DBT_DEV;


-- ============================================================
-- SECTION 3: REGISTER RSA PUBLIC KEY
-- ============================================================

-- Generate an independent encrypted RSA private key locally.
-- Extract the corresponding public key.
-- Register only the public key in Snowflake.
--
-- Execute manually after replacing the placeholder.
--
-- ALTER USER KALYAN_DBT_DEV
--     SET RSA_PUBLIC_KEY = '<BASE64_PUBLIC_KEY>';
--
-- Never include the private key or passphrase in this file.

DESC USER KALYAN_DBT_DEV;


-- ============================================================
-- SECTION 4: CREATE PERSONAL DEVELOPMENT SCHEMA
-- ============================================================

USE ROLE DATA_ENGINEER_DEV_ROLE;

USE SECONDARY ROLES NONE;

USE WAREHOUSE DEV_WH;

USE DATABASE HEALTHCARE_DEV;

CREATE SCHEMA IF NOT EXISTS HEALTHCARE_DEV.DBT_KALYAN
    COMMENT = 'Personal dbt Cloud development schema for Kalyan';

USE SCHEMA DBT_KALYAN;


-- ============================================================
-- SECTION 5: VALIDATE DEVELOPMENT SCHEMA
-- ============================================================

SHOW SCHEMAS LIKE 'DBT_KALYAN'
    IN DATABASE HEALTHCARE_DEV;

SELECT
    CURRENT_USER() AS ACTIVE_USER,
    CURRENT_ROLE() AS ACTIVE_ROLE,
    CURRENT_WAREHOUSE() AS ACTIVE_WAREHOUSE,
    CURRENT_DATABASE() AS ACTIVE_DATABASE,
    CURRENT_SCHEMA() AS ACTIVE_SCHEMA,
    CURRENT_SECONDARY_ROLES() AS SECONDARY_ROLES;

-- The worksheet user may differ from KALYAN_DBT_DEV.
-- Actual personal identity authentication is validated
-- separately using the Python connection test.


-- ============================================================
-- SECTION 6: VALIDATE USER CONFIGURATION
-- ============================================================

USE ROLE SECURITYADMIN;

DESC USER KALYAN_DBT_DEV;

SHOW GRANTS TO USER KALYAN_DBT_DEV;

SHOW GRANTS TO ROLE DATA_ENGINEER_DEV_ROLE;

SHOW FUTURE GRANTS TO ROLE DATA_ENGINEER_DEV_ROLE;


-- ============================================================
-- SECTION 7: DBT CLOUD CONFIGURATION REFERENCE
-- ============================================================

-- Project             : Healthcare Data Engineering
-- Connection          : Snowflake
-- Environment         : Development
-- Authentication      : Key pair
-- Username            : KALYAN_DBT_DEV
-- Role                : DATA_ENGINEER_DEV_ROLE
-- Warehouse           : DEV_WH
-- Database            : HEALTHCARE_DEV
-- Schema              : DBT_KALYAN
-- Project subdirectory: transformation/dbt
--
-- Private key and passphrase are configured securely
-- through dbt Cloud personal development credentials.
--
-- Native dbt execution validation remains pending.


-- ============================================================
-- SECTION 8: AUTOMATED VALIDATION REFERENCE
-- ============================================================

-- Execute from the project root using personal credentials:
--
-- python -m scripts.snowflake.test_connection
-- python -m scripts.snowflake.test_developer_rbac
--
-- Validation results:
--   Session validation       : PASS
--   Warehouse isolation      : 3/3
--   Database isolation       : 3/3
--   Schema isolation         : 10/10
--   Role isolation           : 11/11
--   Functional permissions   : 12/12
--   Total RBAC tests         : 39/39
--   Cleanup errors           : 0
--   Independent cleanup      : PASS
--   RSA fingerprint match    : PASS


-- ============================================================
-- SECTION 9: SECURITY DESIGN LIMITATIONS
-- ============================================================

-- DBT_KALYAN provides personal development namespace separation.
--
-- DATA_ENGINEER_DEV_ROLE is a shared development role.
-- Therefore, this design does not enforce exclusive per-user
-- schema access.
--
-- Production implementations may require dedicated per-user
-- roles and more restrictive development permissions.
--
-- PUBLIC role privileges are outside this validation scope.
--
-- QA and PROD deployment credentials remain separate from
-- personal development credentials.


-- ============================================================
-- END OF SCRIPT
-- ============================================================
