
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
--
-- =====================================================

USE ROLE SECURITYADMIN;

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

DESC USER SVC_DBT_DEV;

SELECT
    "property",
    "value"
FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))
WHERE "property" IN (
    'TYPE',
    'RSA_PUBLIC_KEY_FP',
    'RSA_PUBLIC_KEY_2_FP'
);

-- 1.4 Validate authentication status

SHOW USERS LIKE 'SVC_DBT_DEV';

-- Implementation status:
-- RSA key pair generated: COMPLETED
-- Public key registration: COMPLETED
-- SHA-256 fingerprint comparison: MATCHED
-- Connection testing: PENDING


-- =====================================================
-- 2. DBT QA SERVICE ACCOUNT
-- =====================================================

-- Pending implementation


-- =====================================================
-- 3. DBT PRODUCTION SERVICE ACCOUNT
-- =====================================================

-- Pending implementation


-- =====================================================
-- 4. AWS GLUE SERVICE ACCOUNTS
-- =====================================================

-- Pending connector authentication compatibility validation


-- =====================================================
-- 5. POWER BI SERVICE ACCOUNT
-- =====================================================

-- Pending connector authentication compatibility validation
