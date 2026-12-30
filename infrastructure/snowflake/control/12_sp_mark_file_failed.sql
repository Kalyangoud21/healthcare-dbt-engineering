CREATE OR REPLACE PROCEDURE
    HEALTHCARE_DEV.CONTROL.SP_MARK_FILE_FAILED(
        P_CONFIG_ID NUMBER,
        P_BATCH_ID VARCHAR,
        P_FILE_ID VARCHAR,
        P_GLUE_JOB_RUN_ID VARCHAR,
        P_FAILED_STAGE VARCHAR,
        P_ERROR_MESSAGE VARCHAR
    )
COPY GRANTS
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$

DECLARE

    -- Configuration variables
    V_CONFIG_COUNT          NUMBER;
    V_TARGET_DATABASE       VARCHAR;
    V_TARGET_SCHEMA         VARCHAR;
    V_TARGET_TABLE_NAME     VARCHAR;
    V_STAGING_SCHEMA        VARCHAR;
    V_STAGING_TABLE_NAME    VARCHAR;

    -- Dynamic table names
    V_TARGET_TABLE          VARCHAR;
    V_STAGING_TABLE         VARCHAR;

    -- Batch and file validation variables
    V_BATCH_COUNT           NUMBER;
    V_FILE_COUNT            NUMBER;
    V_LOAD_TYPE             VARCHAR;
    V_FILE_STATUS           VARCHAR;
    V_EXISTING_JOB_RUN_ID   VARCHAR;
    V_GLUE_JOB_RUN_ID       VARCHAR;

    -- Failure information
    V_FAILED_STAGE          VARCHAR;
    V_ERROR_MESSAGE         VARCHAR;

    -- Recovery validation variables
    V_TARGET_COUNT          NUMBER;
    V_STAGE_COUNT           NUMBER;
    V_FILE_STAGE_COUNT      NUMBER;
    V_RECOVERY_REQUIRED     BOOLEAN;

    -- Audit and transaction variables
    V_UPDATED_COUNT         NUMBER;
    V_TRANSACTION_STARTED   BOOLEAN DEFAULT FALSE;


    -- Custom exceptions

    E_CONFIG_INVALID EXCEPTION
        (-20301, 'Invalid ingestion configuration');

    E_BATCH_INVALID EXCEPTION
        (-20302, 'Invalid or inactive batch');

    E_FILE_INVALID EXCEPTION
        (-20303, 'Invalid file registration or status');

    E_STAGE_INVALID EXCEPTION
        (-20304, 'Invalid failure stage');

    E_FILE_ALREADY_LOADED EXCEPTION
        (-20305, 'File already contains records in Bronze');

    E_JOB_RUN_MISMATCH EXCEPTION
        (-20306, 'Glue job run ID mismatch');

    E_AUDIT_UPDATE_FAILED EXCEPTION
        (-20307, 'File audit update failed');

    E_ERROR_INVALID EXCEPTION
        (-20308, 'Error message is required');


BEGIN

    BEGIN TRANSACTION;

    V_TRANSACTION_STARTED := TRUE;


    -- ==============================================
    -- SECTION 1: Validate runtime parameters
    -- ==============================================

    IF (
        P_CONFIG_ID IS NULL

        OR P_BATCH_ID IS NULL

        OR P_FILE_ID IS NULL

        OR TRIM(P_BATCH_ID) = ''

        OR TRIM(P_FILE_ID) = ''
    ) THEN

        RAISE E_FILE_INVALID;

    END IF;


    -- ==============================================
    -- SECTION 2: Validate failure information
    -- ==============================================

    V_FAILED_STAGE :=
        UPPER(TRIM(P_FAILED_STAGE));


    IF (
        COALESCE(V_FAILED_STAGE, '') NOT IN (
            'PREPARATION',
            'GLUE_SUBMISSION',
            'GLUE_EXECUTION',
            'FINALIZATION',
            'RECOVERY'
        )
    ) THEN

        RAISE E_STAGE_INVALID;

    END IF;


    IF (
        P_ERROR_MESSAGE IS NULL
        OR TRIM(P_ERROR_MESSAGE) = ''
    ) THEN

        RAISE E_ERROR_INVALID;

    END IF;


    V_ERROR_MESSAGE :=
        LEFT(TRIM(P_ERROR_MESSAGE), 4000);


    -- ==============================================
    -- SECTION 3: Validate ingestion configuration
    -- ==============================================

    SELECT COUNT(*)

    INTO :V_CONFIG_COUNT

    FROM HEALTHCARE_DEV.CONTROL.INGESTION_CONFIG

    WHERE CONFIG_ID = :P_CONFIG_ID

      AND IS_ENABLED = TRUE;


    IF (V_CONFIG_COUNT <> 1) THEN

        RAISE E_CONFIG_INVALID;

    END IF;


    SELECT
        TARGET_DATABASE,
        TARGET_SCHEMA,
        TARGET_TABLE,
        STAGING_SCHEMA,
        STAGING_TABLE

    INTO
        :V_TARGET_DATABASE,
        :V_TARGET_SCHEMA,
        :V_TARGET_TABLE_NAME,
        :V_STAGING_SCHEMA,
        :V_STAGING_TABLE_NAME

    FROM HEALTHCARE_DEV.CONTROL.INGESTION_CONFIG

    WHERE CONFIG_ID = :P_CONFIG_ID

      AND IS_ENABLED = TRUE;


    -- ==============================================
    -- SECTION 4: Resolve dynamic table names
    -- ==============================================

    IF (

        COALESCE(V_TARGET_DATABASE, '') <> 'HEALTHCARE_DEV'

        OR COALESCE(V_TARGET_SCHEMA, '') <> 'BRONZE'

        OR COALESCE(V_STAGING_SCHEMA, '') <> 'STAGING'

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


    -- ==============================================
    -- SECTION 5: Validate active batch
    -- ==============================================

    SELECT COUNT(*)

    INTO :V_BATCH_COUNT

    FROM HEALTHCARE_DEV.CONTROL.PIPELINE_BATCH_LOG

    WHERE CONFIG_ID = :P_CONFIG_ID

      AND BATCH_ID = :P_BATCH_ID

      AND ENVIRONMENT = 'DEV'

      AND DATA_LAYER = 'BRONZE'

      AND PIPELINE_STATUS = 'STARTED';


    IF (V_BATCH_COUNT <> 1) THEN

        RAISE E_BATCH_INVALID;

    END IF;


    SELECT LOAD_TYPE

    INTO :V_LOAD_TYPE

    FROM HEALTHCARE_DEV.CONTROL.PIPELINE_BATCH_LOG

    WHERE CONFIG_ID = :P_CONFIG_ID

      AND BATCH_ID = :P_BATCH_ID

      AND ENVIRONMENT = 'DEV'

      AND DATA_LAYER = 'BRONZE'

      AND PIPELINE_STATUS = 'STARTED';


    IF (
        COALESCE(V_LOAD_TYPE, '')
            NOT IN ('FULL', 'INCREMENTAL')
    ) THEN

        RAISE E_BATCH_INVALID;

    END IF;


    -- ==============================================
    -- SECTION 6: Validate registered file
    -- ==============================================

    SELECT COUNT(*)

    INTO :V_FILE_COUNT

    FROM HEALTHCARE_DEV.CONTROL.FILE_PROCESSING_CONTROL

    WHERE CONFIG_ID = :P_CONFIG_ID

      AND BATCH_ID = :P_BATCH_ID

      AND FILE_ID = :P_FILE_ID

      AND LOAD_TYPE = :V_LOAD_TYPE

      AND PROCESSING_STATUS IN (
          'DISCOVERED',
          'PROCESSING'
      );


    IF (V_FILE_COUNT <> 1) THEN

        RAISE E_FILE_INVALID;

    END IF;


    SELECT
        PROCESSING_STATUS,
        GLUE_JOB_RUN_ID

    INTO
        :V_FILE_STATUS,
        :V_EXISTING_JOB_RUN_ID

    FROM HEALTHCARE_DEV.CONTROL.FILE_PROCESSING_CONTROL

    WHERE CONFIG_ID = :P_CONFIG_ID

      AND BATCH_ID = :P_BATCH_ID

      AND FILE_ID = :P_FILE_ID

      AND LOAD_TYPE = :V_LOAD_TYPE;


    -- A file that has not entered processing
    -- can fail during preparation or recovery.

    IF (
        V_FILE_STATUS = 'DISCOVERED'

        AND V_FAILED_STAGE NOT IN (
            'PREPARATION',
            'RECOVERY'
        )
    ) THEN

        RAISE E_STAGE_INVALID;

    END IF;


    -- ==============================================
    -- SECTION 7: Validate Glue job run ID
    -- ==============================================

    IF (
        V_EXISTING_JOB_RUN_ID IS NOT NULL

        AND P_GLUE_JOB_RUN_ID IS NOT NULL

        AND V_EXISTING_JOB_RUN_ID <> P_GLUE_JOB_RUN_ID
    ) THEN

        RAISE E_JOB_RUN_MISMATCH;

    END IF;


    V_GLUE_JOB_RUN_ID :=
        COALESCE(
            NULLIF(TRIM(P_GLUE_JOB_RUN_ID), ''),
            V_EXISTING_JOB_RUN_ID
        );


    -- A Glue execution or finalization failure
    -- must have an associated Glue job run ID.

    IF (
        V_FAILED_STAGE IN (
            'GLUE_EXECUTION',
            'FINALIZATION'
        )

        AND V_GLUE_JOB_RUN_ID IS NULL
    ) THEN

        RAISE E_JOB_RUN_MISMATCH;

    END IF;


    -- ==============================================
    -- SECTION 8: Protect successfully loaded data
    -- ==============================================

    SELECT COUNT(*)

    INTO :V_TARGET_COUNT

    FROM IDENTIFIER(:V_TARGET_TABLE)

    WHERE FILE_ID = :P_FILE_ID;


    -- Never mark a file as failed when Bronze
    -- already contains records for that file.

    IF (V_TARGET_COUNT > 0) THEN

        RAISE E_FILE_ALREADY_LOADED;

    END IF;


    -- ==============================================
    -- SECTION 9: Inspect staging for recovery
    -- ==============================================

    SELECT COUNT(*)

    INTO :V_STAGE_COUNT

    FROM IDENTIFIER(:V_STAGING_TABLE);


    SELECT COUNT(*)

    INTO :V_FILE_STAGE_COUNT

    FROM IDENTIFIER(:V_STAGING_TABLE)

    WHERE BATCH_ID = :P_BATCH_ID

      AND FILE_ID = :P_FILE_ID;


    IF (V_STAGE_COUNT > 0) THEN

        V_RECOVERY_REQUIRED := TRUE;

    ELSE

        V_RECOVERY_REQUIRED := FALSE;

    END IF;


    -- ==============================================
    -- SECTION 10: Update file-level failure audit
    -- ==============================================

    UPDATE HEALTHCARE_DEV.CONTROL.FILE_PROCESSING_CONTROL

    SET

        PROCESSING_STATUS = 'FAILED',

        PROCESSING_STAGE = :V_FAILED_STAGE,

        GLUE_JOB_RUN_ID = :V_GLUE_JOB_RUN_ID,

        SOURCE_RECORD_COUNT = NULL,

        TARGET_RECORD_COUNT = :V_TARGET_COUNT,

        REJECTED_RECORD_COUNT = NULL,

        NULL_KEY_COUNT = NULL,

        DUPLICATE_KEY_COUNT = NULL,

        ERROR_MESSAGE = :V_ERROR_MESSAGE,

        END_TIMESTAMP = CURRENT_TIMESTAMP(),

        UPDATED_TIMESTAMP = CURRENT_TIMESTAMP()

    WHERE CONFIG_ID = :P_CONFIG_ID

      AND BATCH_ID = :P_BATCH_ID

      AND FILE_ID = :P_FILE_ID

      AND LOAD_TYPE = :V_LOAD_TYPE

      AND PROCESSING_STATUS IN (
          'DISCOVERED',
          'PROCESSING'
      );


    V_UPDATED_COUNT := SQLROWCOUNT;


    IF (V_UPDATED_COUNT <> 1) THEN

        RAISE E_AUDIT_UPDATE_FAILED;

    END IF;


    -- IMPORTANT:
    --
    -- 1. Do not delete staging records.
    -- 2. Do not update the final batch status.
    -- 3. Do not increment RETRY_COUNT.
    --
    -- RETRY_COUNT will be incremented when an
    -- actual retry attempt is initiated.


    -- ==============================================
    -- SECTION 11: Commit transaction
    -- ==============================================

    COMMIT;

    V_TRANSACTION_STARTED := FALSE;


    -- ==============================================
    -- SECTION 12: Return failure execution summary
    -- ==============================================

    RETURN

        'FILE_FAILED' ||

        ' | CONFIG_ID: ' || P_CONFIG_ID ||

        ' | BATCH_ID: ' || P_BATCH_ID ||

        ' | FILE_ID: ' || P_FILE_ID ||

        ' | GLUE_JOB_RUN_ID: ' ||
        COALESCE(V_GLUE_JOB_RUN_ID, 'NOT_AVAILABLE') ||

        ' | FAILED_STAGE: ' || V_FAILED_STAGE ||

        ' | TARGET_RECORD_COUNT: ' || V_TARGET_COUNT ||

        ' | STAGING_RECORD_COUNT: ' || V_STAGE_COUNT ||

        ' | FILE_STAGING_RECORD_COUNT: ' ||
        V_FILE_STAGE_COUNT ||

        ' | RECOVERY_REQUIRED: ' ||
        IFF(V_RECOVERY_REQUIRED, 'TRUE', 'FALSE');


-- ==============================================
-- SECTION 13: Exception handling
-- ==============================================

EXCEPTION

    WHEN OTHER THEN

        IF (V_TRANSACTION_STARTED) THEN

            ROLLBACK;

        END IF;

        RAISE;

END;

$$;