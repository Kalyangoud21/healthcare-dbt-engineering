
-- =====================================================
-- Project: Healthcare Data Engineering Modernization
-- Module: Snowflake Environment Setup
-- Purpose: Create environment-specific databases
--          and medallion architecture schemas
-- =====================================================

USE ROLE SYSADMIN;

-- =====================================================
-- 1. DEVELOPMENT ENVIRONMENT
-- =====================================================

CREATE DATABASE IF NOT EXISTS HEALTHCARE_DEV
    COMMENT = 'Healthcare development environment';

CREATE SCHEMA IF NOT EXISTS HEALTHCARE_DEV.BRONZE
    COMMENT = 'Raw healthcare source data';

CREATE SCHEMA IF NOT EXISTS HEALTHCARE_DEV.SILVER
    COMMENT = 'Validated and standardized healthcare data';

CREATE SCHEMA IF NOT EXISTS HEALTHCARE_DEV.GOLD
    COMMENT = 'Business-ready healthcare analytical data';

-- =====================================================
-- 2. QA ENVIRONMENT
-- =====================================================

CREATE DATABASE IF NOT EXISTS HEALTHCARE_QA
    COMMENT = 'Healthcare QA and CI/CD environment';

CREATE SCHEMA IF NOT EXISTS HEALTHCARE_QA.BRONZE
    COMMENT = 'Raw healthcare QA data';

CREATE SCHEMA IF NOT EXISTS HEALTHCARE_QA.SILVER
    COMMENT = 'Validated healthcare QA data';

CREATE SCHEMA IF NOT EXISTS HEALTHCARE_QA.GOLD
    COMMENT = 'Healthcare QA analytical data';

-- =====================================================
-- 3. PRODUCTION ENVIRONMENT
-- =====================================================

CREATE DATABASE IF NOT EXISTS HEALTHCARE_PROD
    COMMENT = 'Healthcare production environment';
CREATE SCHEMA IF NOT EXISTS HEALTHCARE_PROD.BRONZE
COMMENT = 'Raw healthcare production data';

CREATE SCHEMA IF NOT EXISTS HEALTHCARE_PROD.SILVER
COMMENT = 'Validated healthcare production data';

CREATE SCHEMA IF NOT EXISTS HEALTHCARE_PROD.GOLD
COMMENT = 'Business ready production analytical data';


-- ==================================================
-- 4. VALIDATION
-- ==================================================

SHOW DATABASES LIKE 'HEALTHCARE_%';

SHOW SCHEMAS IN DATABASE HEALTHCARE_DEV;
SHOW SCHEMAS IN DATABASE HEALTHCARE_QA;
SHOW SCHEMAS IN DATABASE HEALTHCARE_PROD;