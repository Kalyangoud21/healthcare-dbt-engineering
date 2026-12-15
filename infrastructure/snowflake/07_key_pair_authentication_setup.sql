-- =====================================================
-- HEALTHCARE DATA ENGINEERING PROJECT
-- SNOWFLAKE KEY-PAIR AUTHENTICATION
-- =====================================================
--
-- Purpose:
-- Configure RSA key-pair authentication for service users.
--
-- Security standards:
-- 1. Independent RSA keys for each service account.
-- 2. Minimum RSA key size of 2048 bits.
-- 3. Encrypted PKCS#8 private keys.
-- 4. Private keys stored outside the Git repository.
-- 5. Never commit private keys or passphrases.
-- 6. Validate public key fingerprints after registration.
-- 7. Use environment-specific service accounts and roles.
-- 8. Validate authentication and authorization isolation.
--
-- Last validation date: 2026-12-15
--
-- =====================================================

USE ROLE SECURITYADMIN;

USE SECONDARY ROLES NONE;


-- =====================================================
-- 1. DBT DEVELOPMENT SERVICE ACCOUNT
-- =====================================================

-- 1.1 Inspect existing authentication configuration

DESC USER SVC_DBT_DEV;

-- 1.2 Register the environment-specific public key
-- Generate the actual statement locally using PowerShell.
-- Do not overwrite an existing key without reviewing it.
--
-- ALTER USER SVC_DBT_DEV
-- SET RSA_PUBLIC_KEY = '<BASE64_PUBLIC_KEY>';

-- 1.3 Validate public key fingerprint
-- Inspect RSA_PUBLIC_KEY_FP in the DESC USER output.
-- Compare against the locally generated SHA-256 fingerprint.

DESC USER SVC_DBT_DEV;

-- 1.4 Validate authentication status

SHOW USERS LIKE 'SVC_DBT_DEV';

-- Implementation status:
-- RSA key pair generated: COMPLETED
-- Public key registration: COMPLETED
-- SHA-256 fingerprint comparison: MATCHED
-- Python connection testing: PASSED
-- Functional RBAC testing: 64/64 PASSED
-- Authentication isolation testing: 3/3 PASSED
-- Authorization isolation testing: 21/21 PASSED


-- =====================================================
-- 2. DBT QA SERVICE ACCOUNT
-- =====================================================

-- 2.1 Inspect existing authentication configuration

DESC USER SVC_DBT_QA;

-- 2.2 Register the environment-specific public key
-- Generate the actual statement locally using PowerShell.
-- Do not overwrite an existing key without reviewing it.
--
-- ALTER USER SVC_DBT_QA
-- SET RSA_PUBLIC_KEY = '<BASE64_PUBLIC_KEY>';

-- 2.3 Validate public key fingerprint

DESC USER SVC_DBT_QA;

-- 2.4 Validate authentication status

SHOW USERS LIKE 'SVC_DBT_QA';

-- Implementation status:
-- RSA key pair generated: COMPLETED
-- Public key registration: COMPLETED
-- SHA-256 fingerprint comparison: MATCHED
-- Python connection testing: PASSED
-- Authentication isolation testing: 3/3 PASSED
-- Authorization isolation testing: 21/21 PASSED
-- Object-level functional RBAC testing: PENDING


-- =====================================================
-- 3. DBT PRODUCTION SERVICE ACCOUNT
-- =====================================================

-- 3.1 Inspect existing authentication configuration

DESC USER SVC_DBT_PROD;

-- 3.2 Register the environment-specific public key
-- Generate the actual statement locally using PowerShell.
-- Do not overwrite an existing key without reviewing it.
--
-- ALTER USER SVC_DBT_PROD
-- SET RSA_PUBLIC_KEY = '<BASE64_PUBLIC_KEY>';

-- 3.3 Validate public key fingerprint

DESC USER SVC_DBT_PROD;

-- 3.4 Validate authentication status

SHOW USERS LIKE 'SVC_DBT_PROD';

-- Implementation status:
-- RSA key pair generated: COMPLETED
-- Public key registration: COMPLETED
-- SHA-256 fingerprint comparison: MATCHED
-- Python connection testing: PASSED
-- Authentication isolation testing: 3/3 PASSED
-- Authorization isolation testing: 21/21 PASSED
-- Object-level functional RBAC testing: PENDING


-- =====================================================
-- 4. CROSS-ENVIRONMENT SECURITY VALIDATION
-- =====================================================

-- 4.1 Validate service account role assignments

SHOW GRANTS TO USER SVC_DBT_DEV;

SHOW GRANTS TO USER SVC_DBT_QA;

SHOW GRANTS TO USER SVC_DBT_PROD;


-- 4.2 Validate environment-specific role privileges

SHOW GRANTS TO ROLE DBT_DEV_ROLE;

SHOW GRANTS TO ROLE DBT_QA_ROLE;

SHOW GRANTS TO ROLE DBT_PROD_ROLE;


-- 4.3 Validate future grants

SHOW FUTURE GRANTS TO ROLE DBT_DEV_ROLE;

SHOW FUTURE GRANTS TO ROLE DBT_QA_ROLE;

SHOW FUTURE GRANTS TO ROLE DBT_PROD_ROLE;


-- 4.4 Review inherited PUBLIC role privileges

SHOW GRANTS TO ROLE PUBLIC;

SHOW FUTURE GRANTS TO ROLE PUBLIC;


-- 4.5 Automated security validation results
--
-- DEV functional RBAC tests: 64/64 PASSED
--
-- Authentication isolation:
-- Correct key/user combinations: 3/3 ALLOWED
-- Incorrect key/user combinations: 6/6 DENIED
-- Total authentication tests: 9/9 PASSED
--
-- Authorization isolation:
-- DEV authorization tests: 21/21 PASSED
-- QA authorization tests: 21/21 PASSED
-- PROD authorization tests: 21/21 PASSED
--
-- Expected allowed operations: 18/18 VERIFIED
-- Expected denied operations: 45/45 VERIFIED
-- Total authorization tests: 63/63 PASSED
--
-- Combined security tests: 136/136 PASSED
--
-- Validation scripts:
-- scripts/snowflake/test_connection.py
-- scripts/snowflake/test_rbac.py
-- scripts/snowflake/test_authentication_isolation.py
-- scripts/snowflake/test_authorization_isolation.py


-- =====================================================
-- 5. AWS GLUE SERVICE ACCOUNTS
-- =====================================================

-- Development service account: SVC_GLUE_DEV
-- Production service account: SVC_GLUE_PROD
--
-- Pending connector authentication compatibility validation.
-- Pending AWS Secrets Manager integration.


-- =====================================================
-- 6. POWER BI SERVICE ACCOUNT
-- =====================================================

-- Production service account: SVC_POWERBI_PROD
--
-- Pending connector authentication compatibility validation.


-- =====================================================
-- 7. REMAINING SECURITY INTEGRATION
-- =====================================================

-- dbt profiles and native authentication: PENDING
-- GitHub Actions secrets management: PENDING
-- CI/CD deployment validation: PENDING
-- AWS Glue authentication: PENDING
-- Power BI authentication: PENDING
-- Key rotation implementation: PENDING
-- Account-wide PUBLIC privilege hardening: PENDING
--
-- Current validation establishes project-level isolation
-- for the tested dbt service accounts and resources.
--
-- QA and PROD object-level DDL/DML validation remains
-- pending. This is not a complete production security audit.

-- =====================================================
-- END OF KEY-PAIR AUTHENTICATION SETUP
-- =====================================================
