-- ============================================================
-- Healthcare Data Engineering Project
-- Module: Multi-file ingestion
-- Purpose: Enhance file-level execution auditing
-- ============================================================

USE DATABASE HEALTHCARE_DEV;
USE SCHEMA CONTROL;

-- 1. Capture individual Glue job execution

ALTER TABLE HEALTHCARE_DEV.CONTROL.FILE_PROCESSING_CONTROL
ADD COLUMN IF NOT EXISTS GLUE_JOB_RUN_ID VARCHAR(200);

-- 2. Capture file-level null business key counts

ALTER TABLE HEALTHCARE_DEV.CONTROL.FILE_PROCESSING_CONTROL
ADD COLUMN IF NOT EXISTS NULL_KEY_COUNT NUMBER(38,0);

-- 3. Capture file-level duplicate business key counts

ALTER TABLE HEALTHCARE_DEV.CONTROL.FILE_PROCESSING_CONTROL
ADD COLUMN IF NOT EXISTS DUPLICATE_KEY_COUNT NUMBER(38,0);


ALTER TABLE HEALTHCARE_DEV.CONTROL.PIPELINE_BATCH_LOG
ADD COLUMN IF NOT EXISTS DATA_LAYER VARCHAR(20);