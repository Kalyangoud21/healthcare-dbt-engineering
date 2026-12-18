
-- ============================================================
-- Healthcare Data Engineering
-- Module 3.8.1: Metadata Control Schema
-- Environment: DEV
-- ============================================================

USE ROLE SYSADMIN;

USE DATABASE HEALTHCARE_DEV;

-- Create metadata control schema

CREATE SCHEMA IF NOT EXISTS HEALTHCARE_DEV.CONTROL
COMMENT = 'Operational metadata, file processing control and pipeline execution auditing for healthcare ingestion pipelines.';

-- Validate schema creation

SHOW SCHEMAS LIKE 'CONTROL'
IN DATABASE HEALTHCARE_DEV;


-- ============================================================
-- Grant schema access
-- ============================================================

USE ROLE SECURITYADMIN;

GRANT USAGE
ON SCHEMA HEALTHCARE_DEV.CONTROL
TO ROLE GLUE_DEV_ROLE;

GRANT USAGE
ON SCHEMA HEALTHCARE_DEV.CONTROL
TO ROLE DATA_ENGINEER_DEV_ROLE;


-- ============================================================
-- Validate schema grants
-- ============================================================

SHOW GRANTS ON SCHEMA HEALTHCARE_DEV.CONTROL;
