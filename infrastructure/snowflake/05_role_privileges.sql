
-- =====================================================
-- Project: Healthcare Data Engineering Modernization
-- File: 05_role_privileges.sql
-- Purpose: Configure resource and object-level access permissions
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

-- =====================================================
-- 3. SCHEMA LEVEL PERMISSIONS
-- =====================================================

USE ROLE SECURITYADMIN;

-- =====================================================
-- DEVELOPMENT ENVIRONMENT
-- =====================================================

-- AWS Glue: Bronze schema access

GRANT USAGE ON SCHEMA HEALTHCARE_DEV.BRONZE
    TO ROLE GLUE_DEV_ROLE;

-- dbt: Bronze, Silver and Gold schema access

GRANT USAGE ON SCHEMA HEALTHCARE_DEV.BRONZE
    TO ROLE DBT_DEV_ROLE;

GRANT USAGE ON SCHEMA HEALTHCARE_DEV.SILVER
    TO ROLE DBT_DEV_ROLE;

GRANT USAGE ON SCHEMA HEALTHCARE_DEV.GOLD
    TO ROLE DBT_DEV_ROLE;


-- =====================================================
-- QA ENVIRONMENT
-- =====================================================

GRANT USAGE ON SCHEMA HEALTHCARE_QA.BRONZE
    TO ROLE DBT_QA_ROLE;

GRANT USAGE ON SCHEMA HEALTHCARE_QA.SILVER
    TO ROLE DBT_QA_ROLE;

GRANT USAGE ON SCHEMA HEALTHCARE_QA.GOLD
    TO ROLE DBT_QA_ROLE;


-- =====================================================
-- PRODUCTION ENVIRONMENT
-- =====================================================

-- AWS Glue: Bronze schema access

GRANT USAGE ON SCHEMA HEALTHCARE_PROD.BRONZE
    TO ROLE GLUE_PROD_ROLE;

-- dbt: Bronze, Silver and Gold schema access

GRANT USAGE ON SCHEMA HEALTHCARE_PROD.BRONZE
    TO ROLE DBT_PROD_ROLE;

GRANT USAGE ON SCHEMA HEALTHCARE_PROD.SILVER
    TO ROLE DBT_PROD_ROLE;

GRANT USAGE ON SCHEMA HEALTHCARE_PROD.GOLD
    TO ROLE DBT_PROD_ROLE;

-- Power BI: Gold schema access

GRANT USAGE ON SCHEMA HEALTHCARE_PROD.GOLD
    TO ROLE BI_READONLY_ROLE;
-- =====================================================
-- SCHEMA PERMISSION VALIDATION
-- =====================================================

-- Development

SHOW GRANTS ON SCHEMA HEALTHCARE_DEV.BRONZE;
SHOW GRANTS ON SCHEMA HEALTHCARE_DEV.SILVER;
SHOW GRANTS ON SCHEMA HEALTHCARE_DEV.GOLD;

-- QA

SHOW GRANTS ON SCHEMA HEALTHCARE_QA.BRONZE;
SHOW GRANTS ON SCHEMA HEALTHCARE_QA.SILVER;
SHOW GRANTS ON SCHEMA HEALTHCARE_QA.GOLD;

-- Production

SHOW GRANTS ON SCHEMA HEALTHCARE_PROD.BRONZE;
SHOW GRANTS ON SCHEMA HEALTHCARE_PROD.SILVER;
SHOW GRANTS ON SCHEMA HEALTHCARE_PROD.GOLD;

-- =====================================================
-- 4. AWS GLUE BRONZE OBJECT PERMISSIONS
-- =====================================================

USE ROLE SECURITYADMIN;

-- =====================================================
-- DEVELOPMENT ENVIRONMENT
-- =====================================================

-- Existing Bronze tables

GRANT SELECT, INSERT
ON ALL TABLES IN SCHEMA HEALTHCARE_DEV.BRONZE
TO ROLE GLUE_DEV_ROLE;

-- Future Bronze tables

GRANT SELECT, INSERT
ON FUTURE TABLES IN SCHEMA HEALTHCARE_DEV.BRONZE
TO ROLE GLUE_DEV_ROLE;


-- =====================================================
-- PRODUCTION ENVIRONMENT
-- =====================================================

-- Existing Bronze tables

GRANT SELECT, INSERT
ON ALL TABLES IN SCHEMA HEALTHCARE_PROD.BRONZE
TO ROLE GLUE_PROD_ROLE;

-- Future Bronze tables

GRANT SELECT, INSERT
ON FUTURE TABLES IN SCHEMA HEALTHCARE_PROD.BRONZE
TO ROLE GLUE_PROD_ROLE;


-- =====================================================
-- AWS GLUE PERMISSION VALIDATION
-- =====================================================

SHOW GRANTS TO ROLE GLUE_DEV_ROLE;

SHOW FUTURE GRANTS TO ROLE GLUE_DEV_ROLE;

SHOW GRANTS TO ROLE GLUE_PROD_ROLE;

SHOW FUTURE GRANTS TO ROLE GLUE_PROD_ROLE;

-- =====================================================
-- 5. HUMAN DATA ENGINEER DEVELOPMENT PERMISSIONS
-- =====================================================

USE ROLE SECURITYADMIN;

-- =====================================================
-- 5.1 RESOURCE LEVEL PERMISSIONS
-- =====================================================

-- Warehouse access

GRANT USAGE ON WAREHOUSE DEV_WH
    TO ROLE DATA_ENGINEER_DEV_ROLE;

-- Database access

GRANT USAGE ON DATABASE HEALTHCARE_DEV
    TO ROLE DATA_ENGINEER_DEV_ROLE;

-- Bronze schema access

GRANT USAGE ON SCHEMA HEALTHCARE_DEV.BRONZE
    TO ROLE DATA_ENGINEER_DEV_ROLE;

-- Silver schema access

GRANT USAGE ON SCHEMA HEALTHCARE_DEV.SILVER
    TO ROLE DATA_ENGINEER_DEV_ROLE;

-- Gold schema access

GRANT USAGE ON SCHEMA HEALTHCARE_DEV.GOLD
    TO ROLE DATA_ENGINEER_DEV_ROLE;

-- =====================================================
-- RESOURCE PERMISSION VALIDATION
-- =====================================================

SHOW GRANTS TO ROLE DATA_ENGINEER_DEV_ROLE;

-- =====================================================
-- 5.2 HUMAN DEVELOPER DDL PERMISSIONS
-- =====================================================

USE ROLE SECURITYADMIN;

-- =====================================================
-- BRONZE SCHEMA
-- =====================================================

GRANT CREATE TABLE, CREATE VIEW
ON SCHEMA HEALTHCARE_DEV.BRONZE
TO ROLE DATA_ENGINEER_DEV_ROLE;


-- =====================================================
-- SILVER SCHEMA
-- =====================================================

GRANT CREATE TABLE, CREATE VIEW
ON SCHEMA HEALTHCARE_DEV.SILVER
TO ROLE DATA_ENGINEER_DEV_ROLE;


-- =====================================================
-- GOLD SCHEMA
-- =====================================================

GRANT CREATE TABLE, CREATE VIEW
ON SCHEMA HEALTHCARE_DEV.GOLD
TO ROLE DATA_ENGINEER_DEV_ROLE;


-- =====================================================
-- HUMAN DEVELOPER DDL PERMISSION VALIDATION
-- =====================================================

SHOW GRANTS TO ROLE DATA_ENGINEER_DEV_ROLE;

-- =====================================================
-- 5.3 HUMAN DEVELOPER DML AND DATA ACCESS PERMISSIONS
-- =====================================================

USE ROLE SECURITYADMIN;

-- =====================================================
-- BRONZE SCHEMA
-- =====================================================

-- Existing tables

GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE
ON ALL TABLES IN SCHEMA HEALTHCARE_DEV.BRONZE
TO ROLE DATA_ENGINEER_DEV_ROLE;

-- Future tables

GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE
ON FUTURE TABLES IN SCHEMA HEALTHCARE_DEV.BRONZE
TO ROLE DATA_ENGINEER_DEV_ROLE;

-- Existing views

GRANT SELECT
ON ALL VIEWS IN SCHEMA HEALTHCARE_DEV.BRONZE
TO ROLE DATA_ENGINEER_DEV_ROLE;

-- Future views

GRANT SELECT
ON FUTURE VIEWS IN SCHEMA HEALTHCARE_DEV.BRONZE
TO ROLE DATA_ENGINEER_DEV_ROLE;


-- =====================================================
-- SILVER SCHEMA
-- =====================================================

-- Existing tables

GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE
ON ALL TABLES IN SCHEMA HEALTHCARE_DEV.SILVER
TO ROLE DATA_ENGINEER_DEV_ROLE;

-- Future tables

GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE
ON FUTURE TABLES IN SCHEMA HEALTHCARE_DEV.SILVER
TO ROLE DATA_ENGINEER_DEV_ROLE;

-- Existing views

GRANT SELECT
ON ALL VIEWS IN SCHEMA HEALTHCARE_DEV.SILVER
TO ROLE DATA_ENGINEER_DEV_ROLE;

-- Future views

GRANT SELECT
ON FUTURE VIEWS IN SCHEMA HEALTHCARE_DEV.SILVER
TO ROLE DATA_ENGINEER_DEV_ROLE;


-- =====================================================
-- GOLD SCHEMA
-- =====================================================

-- Existing tables

GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE
ON ALL TABLES IN SCHEMA HEALTHCARE_DEV.GOLD
TO ROLE DATA_ENGINEER_DEV_ROLE;

-- Future tables

GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE
ON FUTURE TABLES IN SCHEMA HEALTHCARE_DEV.GOLD
TO ROLE DATA_ENGINEER_DEV_ROLE;

-- Existing views

GRANT SELECT
ON ALL VIEWS IN SCHEMA HEALTHCARE_DEV.GOLD
TO ROLE DATA_ENGINEER_DEV_ROLE;

-- Future views

GRANT SELECT
ON FUTURE VIEWS IN SCHEMA HEALTHCARE_DEV.GOLD
TO ROLE DATA_ENGINEER_DEV_ROLE;


-- =====================================================
-- HUMAN DEVELOPER DML PERMISSION VALIDATION
-- =====================================================

SHOW GRANTS TO ROLE DATA_ENGINEER_DEV_ROLE;

SHOW FUTURE GRANTS TO ROLE DATA_ENGINEER_DEV_ROLE;

-- =====================================================
-- 5.4 HUMAN DEVELOPER SCHEMA CREATION PERMISSIONS
-- =====================================================

USE ROLE SECURITYADMIN;

-- Allow developers to create schemas in DEV only

GRANT CREATE SCHEMA
ON DATABASE HEALTHCARE_DEV
TO ROLE DATA_ENGINEER_DEV_ROLE;


-- =====================================================
-- SCHEMA CREATION PERMISSION VALIDATION
-- =====================================================

SHOW GRANTS TO ROLE DATA_ENGINEER_DEV_ROLE;

-- =====================================================
-- 6. DBT BRONZE READ-ONLY PERMISSIONS
-- =====================================================

USE ROLE SECURITYADMIN;

-- =====================================================
-- DEVELOPMENT ENVIRONMENT
-- =====================================================

-- Existing Bronze tables

GRANT SELECT
ON ALL TABLES IN SCHEMA HEALTHCARE_DEV.BRONZE
TO ROLE DBT_DEV_ROLE;

-- Future Bronze tables

GRANT SELECT
ON FUTURE TABLES IN SCHEMA HEALTHCARE_DEV.BRONZE
TO ROLE DBT_DEV_ROLE;

-- Existing Bronze views

GRANT SELECT
ON ALL VIEWS IN SCHEMA HEALTHCARE_DEV.BRONZE
TO ROLE DBT_DEV_ROLE;

-- Future Bronze views

GRANT SELECT
ON FUTURE VIEWS IN SCHEMA HEALTHCARE_DEV.BRONZE
TO ROLE DBT_DEV_ROLE;


-- =====================================================
-- QA ENVIRONMENT
-- =====================================================

-- Existing Bronze tables

GRANT SELECT
ON ALL TABLES IN SCHEMA HEALTHCARE_QA.BRONZE
TO ROLE DBT_QA_ROLE;

-- Future Bronze tables

GRANT SELECT
ON FUTURE TABLES IN SCHEMA HEALTHCARE_QA.BRONZE
TO ROLE DBT_QA_ROLE;

-- Existing Bronze views

GRANT SELECT
ON ALL VIEWS IN SCHEMA HEALTHCARE_QA.BRONZE
TO ROLE DBT_QA_ROLE;

-- Future Bronze views

GRANT SELECT
ON FUTURE VIEWS IN SCHEMA HEALTHCARE_QA.BRONZE
TO ROLE DBT_QA_ROLE;


-- =====================================================
-- PRODUCTION ENVIRONMENT
-- =====================================================

-- Existing Bronze tables

GRANT SELECT
ON ALL TABLES IN SCHEMA HEALTHCARE_PROD.BRONZE
TO ROLE DBT_PROD_ROLE;

-- Future Bronze tables

GRANT SELECT
ON FUTURE TABLES IN SCHEMA HEALTHCARE_PROD.BRONZE
TO ROLE DBT_PROD_ROLE;

-- Existing Bronze views

GRANT SELECT
ON ALL VIEWS IN SCHEMA HEALTHCARE_PROD.BRONZE
TO ROLE DBT_PROD_ROLE;

-- Future Bronze views

GRANT SELECT
ON FUTURE VIEWS IN SCHEMA HEALTHCARE_PROD.BRONZE
TO ROLE DBT_PROD_ROLE;


-- =====================================================
-- DBT BRONZE PERMISSION VALIDATION
-- =====================================================

-- Development

SHOW GRANTS TO ROLE DBT_DEV_ROLE;

SHOW FUTURE GRANTS TO ROLE DBT_DEV_ROLE;

-- QA

SHOW GRANTS TO ROLE DBT_QA_ROLE;

SHOW FUTURE GRANTS TO ROLE DBT_QA_ROLE;

-- Production

SHOW GRANTS TO ROLE DBT_PROD_ROLE;

SHOW FUTURE GRANTS TO ROLE DBT_PROD_ROLE;

-- =====================================================
-- 7. DBT SILVER AND GOLD MODEL PERMISSIONS
-- =====================================================

USE ROLE SECURITYADMIN;

-- =====================================================
-- DEVELOPMENT ENVIRONMENT
-- =====================================================

-- Silver model creation

GRANT CREATE TABLE, CREATE VIEW
ON SCHEMA HEALTHCARE_DEV.SILVER
TO ROLE DBT_DEV_ROLE;

-- Gold model creation

GRANT CREATE TABLE, CREATE VIEW
ON SCHEMA HEALTHCARE_DEV.GOLD
TO ROLE DBT_DEV_ROLE;


-- =====================================================
-- QA ENVIRONMENT
-- =====================================================

-- Silver model creation

GRANT CREATE TABLE, CREATE VIEW
ON SCHEMA HEALTHCARE_QA.SILVER
TO ROLE DBT_QA_ROLE;

-- Gold model creation

GRANT CREATE TABLE, CREATE VIEW
ON SCHEMA HEALTHCARE_QA.GOLD
TO ROLE DBT_QA_ROLE;


-- =====================================================
-- PRODUCTION ENVIRONMENT
-- =====================================================

-- Silver model creation

GRANT CREATE TABLE, CREATE VIEW
ON SCHEMA HEALTHCARE_PROD.SILVER
TO ROLE DBT_PROD_ROLE;

-- Gold model creation

GRANT CREATE TABLE, CREATE VIEW
ON SCHEMA HEALTHCARE_PROD.GOLD
TO ROLE DBT_PROD_ROLE;


-- =====================================================
-- DBT SILVER AND GOLD PERMISSION VALIDATION
-- =====================================================

SHOW GRANTS TO ROLE DBT_DEV_ROLE;

SHOW GRANTS TO ROLE DBT_QA_ROLE;

SHOW GRANTS TO ROLE DBT_PROD_ROLE;


-- =====================================================
-- 8. POWER BI GOLD READ-ONLY PERMISSIONS
-- =====================================================

USE ROLE SECURITYADMIN;

-- =====================================================
-- PRODUCTION GOLD TABLE PERMISSIONS
-- =====================================================

-- Existing Gold tables

GRANT SELECT
ON ALL TABLES IN SCHEMA HEALTHCARE_PROD.GOLD
TO ROLE BI_READONLY_ROLE;

-- Future Gold tables

GRANT SELECT
ON FUTURE TABLES IN SCHEMA HEALTHCARE_PROD.GOLD
TO ROLE BI_READONLY_ROLE;


-- =====================================================
-- PRODUCTION GOLD VIEW PERMISSIONS
-- =====================================================

-- Existing Gold views

GRANT SELECT
ON ALL VIEWS IN SCHEMA HEALTHCARE_PROD.GOLD
TO ROLE BI_READONLY_ROLE;

-- Future Gold views

GRANT SELECT
ON FUTURE VIEWS IN SCHEMA HEALTHCARE_PROD.GOLD
TO ROLE BI_READONLY_ROLE;


-- =====================================================
-- POWER BI PERMISSION VALIDATION
-- =====================================================

SHOW GRANTS TO ROLE BI_READONLY_ROLE;

SHOW FUTURE GRANTS TO ROLE BI_READONLY_ROLE;
