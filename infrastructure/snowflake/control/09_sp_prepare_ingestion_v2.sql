CREATE OR REPLACE PROCEDURE
    HEALTHCARE_DEV.CONTROL.SP_PREPARE_INGESTION(
        P_CONFIG_ID NUMBER,
        P_BATCH_ID VARCHAR,
        P_FILE_ID VARCHAR
    )
COPY GRANTS
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE

    V_COUNT NUMBER;
    V_EXPECTED_FILES NUMBER;
    V_REGISTERED_FILES NUMBER;

    V_TARGET_DATABASE VARCHAR;
    V_TARGET_SCHEMA VARCHAR;
    V_TARGET_TABLE_NAME VARCHAR;
    V_STAGING_SCHEMA VARCHAR;
    V_STAGING_TABLE_NAME VARCHAR;
    V_WRITE_MODE VARCHAR;

    V_TARGET_TABLE VARCHAR;
    V_STAGING_TABLE VARCHAR;

    V_LOAD_TYPE VARCHAR;
    V_SOURCE_FILE VARCHAR;

    V_TRANSACTION_STARTED BOOLEAN DEFAULT FALSE;

    E_CONFIG_INVALID EXCEPTION
        (-20101, 'Invalid ingestion configuration');

    E_BATCH_INVALID EXCEPTION
        (-20102, 'Invalid or inactive batch');

    E_FILE_INVALID EXCEPTION
        (-20103, 'Invalid or ineligible source file');

    E_FILE_EXISTS EXCEPTION
        (-20104, 'File already exists in Bronze');

    E_STAGING_NOT_EMPTY EXCEPTION
        (-20105, 'Staging contains incomplete load data');

    E_AUDIT_UPDATE_FAILED EXCEPTION
        (-20106, 'Audit update affected unexpected rows');

    E_FILE_IN_PROGRESS EXCEPTION
        (-20107, 'Another file is currently processing');

BEGIN

    BEGIN TRANSACTION;

    V_TRANSACTION_STARTED := TRUE;

    -- ========================================================
    -- 1. Validate ingestion configuration
    -- ========================================================

    SELECT COUNT(*)
    INTO :V_COUNT
    FROM HEALTHCARE_DEV.CONTROL.INGESTION_CONFIG
    WHERE CONFIG_ID = :P_CONFIG_ID
      AND IS_ENABLED = TRUE;

    IF (V_COUNT <> 1) THEN
        RAISE E_CONFIG_INVALID;
    END IF;

    SELECT
        TARGET_DATABASE,
        TARGET_SCHEMA,
        TARGET_TABLE,
        STAGING_SCHEMA,
        STAGING_TABLE,
        WRITE_MODE
    INTO
        :V_TARGET_DATABASE,
        :V_TARGET_SCHEMA,
        :V_TARGET_TABLE_NAME,
        :V_STAGING_SCHEMA,
        :V_STAGING_TABLE_NAME,
        :V_WRITE_MODE
    FROM HEALTHCARE_DEV.CONTROL.INGESTION_CONFIG
    WHERE CONFIG_ID = :P_CONFIG_ID
      AND IS_ENABLED = TRUE;

    -- ========================================================
    -- 2. Resolve dynamic table names
    -- ========================================================

    IF (
        COALESCE(V_TARGET_DATABASE, '') <> 'HEALTHCARE_DEV'
        OR COALESCE(V_TARGET_SCHEMA, '') <> 'BRONZE'
        OR COALESCE(V_STAGING_SCHEMA, '') <> 'STAGING'
        OR COALESCE(V_WRITE_MODE, '') <> 'APPEND'
        OR NOT REGEXP_LIKE(
            COALESCE(V_TARGET_TABLE_NAME, ''),
            '^[A-Z_][A-Z0-9_]*$'
        )
        OR NOT REGEXP_LIKE(
            COALESCE(V_STAGING_TABLE_NAME, ''),
            '^[A-Z_][A-Z0-9_]*$'
        )
    ) THEN
        RAISE E_CONFIG_INVALID;
    END IF;

    V_TARGET_TABLE :=
        V_TARGET_DATABASE || '.' ||
        V_TARGET_SCHEMA || '.' ||
        V_TARGET_TABLE_NAME;

    V_STAGING_TABLE :=
        V_TARGET_DATABASE || '.' ||
        V_STAGING_SCHEMA || '.' ||
        V_STAGING_TABLE_NAME;

    -- ========================================================
    -- 3. Validate active batch
    -- ========================================================

    SELECT COUNT(*)
    INTO :V_COUNT
    FROM HEALTHCARE_DEV.CONTROL.PIPELINE_BATCH_LOG
    WHERE CONFIG_ID = :P_CONFIG_ID
      AND ENVIRONMENT = 'DEV'
      AND PIPELINE_STATUS = 'STARTED';

    IF (V_COUNT <> 1) THEN
        RAISE E_BATCH_INVALID;
    END IF;

    SELECT COUNT(*)
    INTO :V_COUNT
    FROM HEALTHCARE_DEV.CONTROL.PIPELINE_BATCH_LOG
    WHERE CONFIG_ID = :P_CONFIG_ID
      AND BATCH_ID = :P_BATCH_ID
      AND ENVIRONMENT = 'DEV'
      AND DATA_LAYER = 'BRONZE'
      AND PIPELINE_STATUS = 'STARTED';

    IF (V_COUNT <> 1) THEN
        RAISE E_BATCH_INVALID;
    END IF;

    SELECT
        LOAD_TYPE,
        FILES_DISCOVERED - FILES_SKIPPED
    INTO
        :V_LOAD_TYPE,
        :V_EXPECTED_FILES
    FROM HEALTHCARE_DEV.CONTROL.PIPELINE_BATCH_LOG
    WHERE CONFIG_ID = :P_CONFIG_ID
      AND BATCH_ID = :P_BATCH_ID;

    IF (
        COALESCE(V_LOAD_TYPE, '')
            NOT IN ('FULL', 'INCREMENTAL')
        OR COALESCE(V_EXPECTED_FILES, 0) <= 0
    ) THEN
        RAISE E_BATCH_INVALID;
    END IF;

    -- ========================================================
    -- 4. Validate total registered files
    -- ========================================================

    SELECT COUNT(*)
    INTO :V_REGISTERED_FILES
    FROM HEALTHCARE_DEV.CONTROL.FILE_PROCESSING_CONTROL
    WHERE CONFIG_ID = :P_CONFIG_ID
      AND BATCH_ID = :P_BATCH_ID
      AND LOAD_TYPE = :V_LOAD_TYPE;

    IF (V_REGISTERED_FILES <> V_EXPECTED_FILES) THEN
        RAISE E_BATCH_INVALID;
    END IF;

    -- ========================================================
    -- 5. Validate requested source file
    -- ========================================================

    SELECT COUNT(*)
    INTO :V_COUNT
    FROM HEALTHCARE_DEV.CONTROL.FILE_PROCESSING_CONTROL
    WHERE CONFIG_ID = :P_CONFIG_ID
      AND BATCH_ID = :P_BATCH_ID
      AND FILE_ID = :P_FILE_ID
      AND LOAD_TYPE = :V_LOAD_TYPE
      AND PROCESSING_STATUS = 'DISCOVERED'
      AND PROCESSING_STAGE = 'REGISTRATION';

    IF (V_COUNT <> 1) THEN
        RAISE E_FILE_INVALID;
    END IF;

    SELECT SOURCE_FILE
    INTO :V_SOURCE_FILE
    FROM HEALTHCARE_DEV.CONTROL.FILE_PROCESSING_CONTROL
    WHERE CONFIG_ID = :P_CONFIG_ID
      AND BATCH_ID = :P_BATCH_ID
      AND FILE_ID = :P_FILE_ID;

    -- ========================================================
    -- 6. Check for another in-progress file
    -- ========================================================

    SELECT COUNT(*)
    INTO :V_COUNT
    FROM HEALTHCARE_DEV.CONTROL.FILE_PROCESSING_CONTROL
    WHERE CONFIG_ID = :P_CONFIG_ID
      AND PROCESSING_STATUS = 'PROCESSING';

    IF (V_COUNT > 0) THEN
        RAISE E_FILE_IN_PROGRESS;
    END IF;

    -- ========================================================
    -- 7. Prevent duplicate Bronze ingestion
    -- ========================================================

    SELECT COUNT(*)
    INTO :V_COUNT
    FROM IDENTIFIER(:V_TARGET_TABLE)
    WHERE FILE_ID = :P_FILE_ID;

    IF (V_COUNT > 0) THEN
        RAISE E_FILE_EXISTS;
    END IF;

    -- ========================================================
    -- 8. Validate staging readiness
    -- ========================================================

    SELECT COUNT(*)
    INTO :V_COUNT
    FROM IDENTIFIER(:V_STAGING_TABLE);

    IF (V_COUNT > 0) THEN
        RAISE E_STAGING_NOT_EMPTY;
    END IF;

    -- ========================================================
    -- 9. Update individual file audit
    -- ========================================================

    UPDATE HEALTHCARE_DEV.CONTROL.FILE_PROCESSING_CONTROL
    SET
        PROCESSING_STATUS = 'PROCESSING',
        PROCESSING_STAGE = 'STAGING_LOAD',
        START_TIMESTAMP = CURRENT_TIMESTAMP(),
        UPDATED_TIMESTAMP = CURRENT_TIMESTAMP(),
        ERROR_MESSAGE = NULL
    WHERE CONFIG_ID = :P_CONFIG_ID
      AND BATCH_ID = :P_BATCH_ID
      AND FILE_ID = :P_FILE_ID
      AND PROCESSING_STATUS = 'DISCOVERED'
      AND PROCESSING_STAGE = 'REGISTRATION';

    V_COUNT := SQLROWCOUNT;

    IF (V_COUNT <> 1) THEN
        RAISE E_AUDIT_UPDATE_FAILED;
    END IF;

    -- ========================================================
    -- 10. Update parent batch processing stage
    -- ========================================================

    UPDATE HEALTHCARE_DEV.CONTROL.PIPELINE_BATCH_LOG
    SET
        PROCESSING_STAGE = 'FILE_PROCESSING',
        ERROR_MESSAGE = NULL
    WHERE CONFIG_ID = :P_CONFIG_ID
      AND BATCH_ID = :P_BATCH_ID
      AND PIPELINE_STATUS = 'STARTED';

    V_COUNT := SQLROWCOUNT;

    IF (V_COUNT <> 1) THEN
        RAISE E_AUDIT_UPDATE_FAILED;
    END IF;

    COMMIT;

    V_TRANSACTION_STARTED := FALSE;

    RETURN
        'READY' ||
        ' | CONFIG_ID: ' || P_CONFIG_ID ||
        ' | BATCH_ID: ' || P_BATCH_ID ||
        ' | FILE_ID: ' || P_FILE_ID ||
        ' | LOAD_TYPE: ' || V_LOAD_TYPE ||
        ' | SOURCE: ' || V_SOURCE_FILE ||
        ' | STAGING: ' || V_STAGING_TABLE;

EXCEPTION

    WHEN OTHER THEN

        IF (V_TRANSACTION_STARTED) THEN
            ROLLBACK;
        END IF;

        RAISE;

END;
$$;