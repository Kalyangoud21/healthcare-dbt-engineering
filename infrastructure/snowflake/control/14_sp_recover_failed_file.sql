CREATE OR REPLACE PROCEDURE
    HEALTHCARE_DEV.CONTROL.SP_RECOVER_FAILED_FILE(
        P_CONFIG_ID NUMBER,
        P_BATCH_ID VARCHAR,
        P_FILE_ID VARCHAR,
        P_GLUE_JOB_RUN_ID VARCHAR,
        P_EXPECTED_STAGE_COUNT NUMBER,
        P_APPROVE_CLEANUP BOOLEAN,
        P_REQUEUE BOOLEAN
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

    -- Dynamic tables
    V_TARGET_TABLE          VARCHAR;
    V_STAGING_TABLE         VARCHAR;

    -- Batch and file validation
    V_BATCH_COUNT           NUMBER;
    V_FILE_COUNT            NUMBER;
    V_LOAD_TYPE             VARCHAR;
    V_SOURCE_FILE           VARCHAR;
    V_GLUE_JOB_RUN_ID       VARCHAR;

    -- Previous file execution information
    V_PREVIOUS_STATUS       VARCHAR;
    V_PREVIOUS_STAGE        VARCHAR;
    V_PREVIOUS_ERROR        VARCHAR;
    V_PREVIOUS_RETRY_COUNT  NUMBER;
    V_NEW_RETRY_COUNT       NUMBER;

    -- Recovery metrics
    V_TARGET_COUNT          NUMBER;
    V_STAGE_COUNT           NUMBER;
    V_MATCHING_STAGE_COUNT  NUMBER;
    V_DELETED_COUNT         NUMBER DEFAULT 0;

    -- Recovery audit
    V_RECOVERY_ID           VARCHAR;
    V_RECOVERY_ACTION       VARCHAR;

    -- Transaction variables
    V_UPDATED_COUNT         NUMBER;
    V_TRANSACTION_STARTED   BOOLEAN DEFAULT FALSE;


    -- Custom exceptions

    E_CONFIG_INVALID EXCEPTION
        (-20401, 'Invalid ingestion configuration');

    E_BATCH_INVALID EXCEPTION
        (-20402, 'Invalid or inactive batch');

    E_FILE_INVALID EXCEPTION
        (-20403, 'File is not eligible for recovery');

    E_FILE_EXISTS EXCEPTION
        (-20404, 'File already contains records in Bronze');

    E_JOB_RUN_MISMATCH EXCEPTION
        (-20405, 'Glue job run ID mismatch');

    E_STAGE_MISMATCH EXCEPTION
        (-20406, 'Staging contains unexpected execution data');

    E_CLEANUP_NOT_APPROVED EXCEPTION
        (-20407, 'Staging cleanup requires explicit approval');

    E_COUNT_MISMATCH EXCEPTION
        (-20408, 'Expected staging count does not match');

    E_CLEANUP_FAILED EXCEPTION
        (-20409, 'Staging cleanup validation failed');

    E_AUDIT_FAILED EXCEPTION
        (-20410, 'Recovery audit update failed');

    E_PARAMETER_INVALID EXCEPTION
        (-20411, 'Invalid recovery parameters');


BEGIN

    BEGIN TRANSACTION;

    V_TRANSACTION_STARTED := TRUE;


    -- ==============================================
    -- SECTION 1: Validate recovery parameters
    -- ==============================================

    IF (

        P_CONFIG_ID IS NULL

        OR P_BATCH_ID IS NULL

        OR P_FILE_ID IS NULL

        OR TRIM(P_BATCH_ID) = ''

        OR TRIM(P_FILE_ID) = ''

        OR P_EXPECTED_STAGE_COUNT IS NULL

        OR P_EXPECTED_STAGE_COUNT < 0

        OR P_APPROVE_CLEANUP IS NULL

        OR P_REQUEUE IS NULL

    ) THEN

        RAISE E_PARAMETER_INVALID;

    END IF;


    -- ==============================================
    -- SECTION 2: Validate configuration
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
    -- SECTION 3: Resolve dynamic table names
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
    -- SECTION 4: Validate active batch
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


    -- ==============================================
    -- SECTION 5: Validate failed file registration
    -- ==============================================

    SELECT COUNT(*)

    INTO :V_FILE_COUNT

    FROM HEALTHCARE_DEV.CONTROL.FILE_PROCESSING_CONTROL

    WHERE CONFIG_ID = :P_CONFIG_ID

      AND BATCH_ID = :P_BATCH_ID

      AND FILE_ID = :P_FILE_ID

      AND LOAD_TYPE = :V_LOAD_TYPE

      AND PROCESSING_STATUS = 'FAILED';


    IF (V_FILE_COUNT <> 1) THEN

        RAISE E_FILE_INVALID;

    END IF;


    -- Retrieve previous execution details

    SELECT

        SOURCE_FILE,

        GLUE_JOB_RUN_ID,

        PROCESSING_STATUS,

        PROCESSING_STAGE,

        ERROR_MESSAGE,

        COALESCE(RETRY_COUNT, 0)

    INTO

        :V_SOURCE_FILE,

        :V_GLUE_JOB_RUN_ID,

        :V_PREVIOUS_STATUS,

        :V_PREVIOUS_STAGE,

        :V_PREVIOUS_ERROR,

        :V_PREVIOUS_RETRY_COUNT

    FROM HEALTHCARE_DEV.CONTROL.FILE_PROCESSING_CONTROL

    WHERE CONFIG_ID = :P_CONFIG_ID

      AND BATCH_ID = :P_BATCH_ID

      AND FILE_ID = :P_FILE_ID

      AND LOAD_TYPE = :V_LOAD_TYPE

      AND PROCESSING_STATUS = 'FAILED';


    -- ==============================================
    -- SECTION 6: Validate previous Glue job run ID
    -- ==============================================

    -- EQUAL_NULL allows two NULL run IDs to match.
    -- This supports failures before Glue submission.

    IF (
        NOT EQUAL_NULL(
            V_GLUE_JOB_RUN_ID,
            P_GLUE_JOB_RUN_ID
        )
    ) THEN

        RAISE E_JOB_RUN_MISMATCH;

    END IF;


    -- ==============================================
    -- SECTION 7: Prevent duplicate Bronze ingestion
    -- ==============================================

    SELECT COUNT(*)

    INTO :V_TARGET_COUNT

    FROM IDENTIFIER(:V_TARGET_TABLE)

    WHERE FILE_ID = :P_FILE_ID;


    IF (V_TARGET_COUNT > 0) THEN

        RAISE E_FILE_EXISTS;

    END IF;


    -- ==============================================
    -- SECTION 8: Inspect existing staging records
    -- ==============================================

    SELECT COUNT(*)

    INTO :V_STAGE_COUNT

    FROM IDENTIFIER(:V_STAGING_TABLE);


    SELECT COUNT(*)

    INTO :V_MATCHING_STAGE_COUNT

    FROM IDENTIFIER(:V_STAGING_TABLE)

    WHERE BATCH_ID = :P_BATCH_ID

      AND FILE_ID = :P_FILE_ID

      AND GLUE_JOB_RUN_ID = :P_GLUE_JOB_RUN_ID

      AND SOURCE_FILE = :V_SOURCE_FILE

      AND LOAD_TYPE = :V_LOAD_TYPE;


    -- Prevent deletion when staging contains records
    -- belonging to another file or execution.

    IF (
        V_STAGE_COUNT <> V_MATCHING_STAGE_COUNT
    ) THEN

        RAISE E_STAGE_MISMATCH;

    END IF;


    -- Ensure staging still contains the exact number
    -- of records approved for recovery.

    IF (
        V_STAGE_COUNT <> P_EXPECTED_STAGE_COUNT
    ) THEN

        RAISE E_COUNT_MISMATCH;

    END IF;


    -- ==============================================
    -- SECTION 9: Require explicit cleanup approval
    -- ==============================================

    IF (

        V_STAGE_COUNT > 0

        AND P_APPROVE_CLEANUP = FALSE

    ) THEN

        RAISE E_CLEANUP_NOT_APPROVED;

    END IF;


    -- Existing staging records must have a known
    -- Glue job run ID before they can be deleted.

    IF (

        V_STAGE_COUNT > 0

        AND P_GLUE_JOB_RUN_ID IS NULL

    ) THEN

        RAISE E_JOB_RUN_MISMATCH;

    END IF;


    -- ==============================================
    -- SECTION 10: Clean up failed execution records
    -- ==============================================

    IF (V_STAGE_COUNT > 0) THEN


        DELETE FROM IDENTIFIER(:V_STAGING_TABLE)

        WHERE BATCH_ID = :P_BATCH_ID

          AND FILE_ID = :P_FILE_ID

          AND GLUE_JOB_RUN_ID = :P_GLUE_JOB_RUN_ID

          AND SOURCE_FILE = :V_SOURCE_FILE

          AND LOAD_TYPE = :V_LOAD_TYPE;


        V_DELETED_COUNT := SQLROWCOUNT;


        IF (
            V_DELETED_COUNT <> V_STAGE_COUNT
        ) THEN

            RAISE E_CLEANUP_FAILED;

        END IF;


    END IF;


    -- Confirm staging readiness after cleanup

    SELECT COUNT(*)

    INTO :V_MATCHING_STAGE_COUNT

    FROM IDENTIFIER(:V_STAGING_TABLE);


    IF (V_MATCHING_STAGE_COUNT <> 0) THEN

        RAISE E_CLEANUP_FAILED;

    END IF;


    -- ==============================================
    -- SECTION 11: Reset failed file for retry
    -- ==============================================

    V_NEW_RETRY_COUNT := V_PREVIOUS_RETRY_COUNT;


    IF (P_REQUEUE = TRUE) THEN

        V_NEW_RETRY_COUNT :=
            V_PREVIOUS_RETRY_COUNT + 1;


        UPDATE HEALTHCARE_DEV.CONTROL.FILE_PROCESSING_CONTROL

        SET

            PROCESSING_STATUS = 'DISCOVERED',

            PROCESSING_STAGE = 'REGISTRATION',

            GLUE_JOB_RUN_ID = NULL,

            SOURCE_RECORD_COUNT = NULL,

            TARGET_RECORD_COUNT = 0,

            REJECTED_RECORD_COUNT = NULL,

            NULL_KEY_COUNT = NULL,

            DUPLICATE_KEY_COUNT = NULL,

            RETRY_COUNT = :V_NEW_RETRY_COUNT,

            ERROR_MESSAGE = NULL,

            START_TIMESTAMP = NULL,

            END_TIMESTAMP = NULL,

            UPDATED_TIMESTAMP = CURRENT_TIMESTAMP()

        WHERE CONFIG_ID = :P_CONFIG_ID

          AND BATCH_ID = :P_BATCH_ID

          AND FILE_ID = :P_FILE_ID

          AND PROCESSING_STATUS = 'FAILED'

          AND EQUAL_NULL(
              GLUE_JOB_RUN_ID,
              :P_GLUE_JOB_RUN_ID
          );


        V_UPDATED_COUNT := SQLROWCOUNT;


        IF (V_UPDATED_COUNT <> 1) THEN

            RAISE E_AUDIT_FAILED;

        END IF;


        V_RECOVERY_ACTION := 'REQUEUE_FOR_RETRY';


    ELSE

        V_RECOVERY_ACTION := 'CLEANUP_ONLY';

    END IF;


    -- ==============================================
    -- SECTION 12: Generate recovery ID
    -- ==============================================

    V_RECOVERY_ID := UUID_STRING();


    -- ==============================================
    -- SECTION 13: Insert recovery audit history
    -- ==============================================

    INSERT INTO HEALTHCARE_DEV.CONTROL.FILE_RECOVERY_LOG
    (
        RECOVERY_ID,

        CONFIG_ID,

        BATCH_ID,

        FILE_ID,

        GLUE_JOB_RUN_ID,

        RECOVERY_ACTION,

        PREVIOUS_STATUS,

        PREVIOUS_STAGE,

        PREVIOUS_ERROR_MESSAGE,

        STAGING_RECORD_COUNT,

        DELETED_RECORD_COUNT,

        PREVIOUS_RETRY_COUNT,

        NEW_RETRY_COUNT,

        RECOVERY_STATUS,

        RECOVERED_BY,

        RECOVERY_TIMESTAMP
    )

    VALUES
    (
        :V_RECOVERY_ID,

        :P_CONFIG_ID,

        :P_BATCH_ID,

        :P_FILE_ID,

        :V_GLUE_JOB_RUN_ID,

        :V_RECOVERY_ACTION,

        :V_PREVIOUS_STATUS,

        :V_PREVIOUS_STAGE,

        :V_PREVIOUS_ERROR,

        :V_STAGE_COUNT,

        :V_DELETED_COUNT,

        :V_PREVIOUS_RETRY_COUNT,

        :V_NEW_RETRY_COUNT,

        'SUCCESS',

        CURRENT_USER(),

        CURRENT_TIMESTAMP()
    );


    V_UPDATED_COUNT := SQLROWCOUNT;


    IF (V_UPDATED_COUNT <> 1) THEN

        RAISE E_AUDIT_FAILED;

    END IF;


    -- ==============================================
    -- SECTION 14: Commit recovery transaction
    -- ==============================================

    COMMIT;

    V_TRANSACTION_STARTED := FALSE;


    -- ==============================================
    -- SECTION 15: Return recovery summary
    -- ==============================================

    RETURN

        'RECOVERY_SUCCESS' ||

        ' | RECOVERY_ID: ' || V_RECOVERY_ID ||

        ' | CONFIG_ID: ' || P_CONFIG_ID ||

        ' | BATCH_ID: ' || P_BATCH_ID ||

        ' | FILE_ID: ' || P_FILE_ID ||

        ' | RECOVERY_ACTION: ' || V_RECOVERY_ACTION ||

        ' | STAGING_RECORD_COUNT: ' || V_STAGE_COUNT ||

        ' | DELETED_RECORD_COUNT: ' || V_DELETED_COUNT ||

        ' | RETRY_COUNT: ' || V_NEW_RETRY_COUNT ||

        ' | FILE_STATUS: ' ||
        IFF(P_REQUEUE, 'DISCOVERED', 'FAILED');


-- ==============================================
-- SECTION 16: Exception handling
-- ==============================================

EXCEPTION

    WHEN OTHER THEN

        IF (V_TRANSACTION_STARTED) THEN

            ROLLBACK;

        END IF;

        RAISE;

END;

$$;