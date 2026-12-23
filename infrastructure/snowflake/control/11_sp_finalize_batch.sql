CREATE OR REPLACE PROCEDURE
    HEALTHCARE_DEV.CONTROL.SP_FINALIZE_BATCH(
        P_CONFIG_ID NUMBER,
        P_BATCH_ID VARCHAR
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
    V_TARGET_SCHEMA         VARCHAR;

    -- Batch variables
    V_BATCH_COUNT           NUMBER;
    V_LOAD_TYPE             VARCHAR;
    V_FILES_DISCOVERED      NUMBER;
    V_FILES_SKIPPED         NUMBER;
    V_FILES_ELIGIBLE        NUMBER;

    -- File-level aggregation variables
    V_REGISTERED_FILES      NUMBER;
    V_DISTINCT_FILES        NUMBER;
    V_FILES_PROCESSED       NUMBER;
    V_FILES_FAILED          NUMBER;
    V_FILES_PENDING         NUMBER;
    V_INVALID_FILES         NUMBER;

    -- Record-level aggregation variables
    V_SOURCE_RECORD_COUNT    NUMBER;
    V_TARGET_RECORD_COUNT    NUMBER;
    V_REJECTED_RECORD_COUNT  NUMBER;
    V_NULL_KEY_COUNT         NUMBER;
    V_DUPLICATE_KEY_COUNT    NUMBER;

    -- Final execution variables
    V_GLUE_JOB_RUN_ID       VARCHAR;
    V_PIPELINE_STATUS       VARCHAR;
    V_PROCESSING_STAGE      VARCHAR;
    V_ERROR_MESSAGE         VARCHAR;

    -- Audit and transaction variables
    V_UPDATED_COUNT         NUMBER;
    V_TRANSACTION_STARTED   BOOLEAN DEFAULT FALSE;


    -- Custom exceptions

    E_CONFIG_INVALID EXCEPTION
        (-20201, 'Invalid ingestion configuration');

    E_BATCH_INVALID EXCEPTION
        (-20202, 'Invalid or inactive batch');

    E_FILE_COUNT_MISMATCH EXCEPTION
        (-20203, 'Registered file count mismatch');

    E_FILES_PENDING EXCEPTION
        (-20204, 'Batch contains unprocessed files');

    E_FILE_STATUS_INVALID EXCEPTION
        (-20205, 'Invalid file registration or status');

    E_AUDIT_UPDATE_FAILED EXCEPTION
        (-20206, 'Batch audit update failed');


BEGIN

    BEGIN TRANSACTION;

    V_TRANSACTION_STARTED := TRUE;


    -- ==============================================
    -- SECTION 1: Validate runtime parameters
    -- ==============================================

    IF (
        P_CONFIG_ID IS NULL

        OR P_BATCH_ID IS NULL

        OR TRIM(P_BATCH_ID) = ''
    ) THEN

        RAISE E_BATCH_INVALID;

    END IF;


    -- ==============================================
    -- SECTION 2: Validate ingestion configuration
    -- ==============================================

    SELECT COUNT(*)

    INTO :V_CONFIG_COUNT

    FROM HEALTHCARE_DEV.CONTROL.INGESTION_CONFIG

    WHERE CONFIG_ID = :P_CONFIG_ID

      AND IS_ENABLED = TRUE;


    IF (V_CONFIG_COUNT <> 1) THEN

        RAISE E_CONFIG_INVALID;

    END IF;


    SELECT TARGET_SCHEMA

    INTO :V_TARGET_SCHEMA

    FROM HEALTHCARE_DEV.CONTROL.INGESTION_CONFIG

    WHERE CONFIG_ID = :P_CONFIG_ID

      AND IS_ENABLED = TRUE;


    IF (
        COALESCE(V_TARGET_SCHEMA, '') <> 'BRONZE'
    ) THEN

        RAISE E_CONFIG_INVALID;

    END IF;


    -- ==============================================
    -- SECTION 3: Validate active batch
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


    -- ==============================================
    -- SECTION 4: Retrieve batch registration details
    -- ==============================================

    SELECT
        LOAD_TYPE,
        FILES_DISCOVERED,
        FILES_SKIPPED

    INTO
        :V_LOAD_TYPE,
        :V_FILES_DISCOVERED,
        :V_FILES_SKIPPED

    FROM HEALTHCARE_DEV.CONTROL.PIPELINE_BATCH_LOG

    WHERE CONFIG_ID = :P_CONFIG_ID

      AND BATCH_ID = :P_BATCH_ID

      AND ENVIRONMENT = 'DEV'

      AND DATA_LAYER = 'BRONZE'

      AND PIPELINE_STATUS = 'STARTED';


    IF (
        COALESCE(V_LOAD_TYPE, '')
            NOT IN ('FULL', 'INCREMENTAL')

        OR V_FILES_DISCOVERED IS NULL

        OR V_FILES_SKIPPED IS NULL

        OR V_FILES_DISCOVERED < 0

        OR V_FILES_SKIPPED < 0

        OR V_FILES_SKIPPED > V_FILES_DISCOVERED
    ) THEN

        RAISE E_BATCH_INVALID;

    END IF;


    -- Calculate eligible files

    V_FILES_ELIGIBLE :=
        V_FILES_DISCOVERED - V_FILES_SKIPPED;


    -- ==============================================
    -- SECTION 5: Aggregate file-level audit metrics
    -- ==============================================

    SELECT

        COUNT(*),

        COUNT(DISTINCT FILE_ID),

        COALESCE(
            COUNT_IF(
                PROCESSING_STATUS = 'SUCCESS'
            ),
            0
        ),

        COALESCE(
            COUNT_IF(
                PROCESSING_STATUS = 'FAILED'
            ),
            0
        ),

        COALESCE(
            COUNT_IF(
                PROCESSING_STATUS IN (
                    'DISCOVERED',
                    'PROCESSING'
                )
            ),
            0
        ),

        COALESCE(
            COUNT_IF(

                CONFIG_ID <> :P_CONFIG_ID

                OR COALESCE(LOAD_TYPE, '') <> :V_LOAD_TYPE

                OR COALESCE(PROCESSING_STATUS, '')
                    NOT IN (
                        'DISCOVERED',
                        'PROCESSING',
                        'SUCCESS',
                        'FAILED'
                    )

                OR (
                    PROCESSING_STATUS = 'SUCCESS'
                    AND COALESCE(PROCESSING_STAGE, '')
                        <> 'COMPLETED'
                )
            ),
            0
        ),

        CASE
            WHEN COUNT(SOURCE_RECORD_COUNT) = COUNT(*)
            THEN COALESCE(SUM(SOURCE_RECORD_COUNT), 0)
            ELSE NULL
        END,

        CASE
            WHEN COUNT(TARGET_RECORD_COUNT) = COUNT(*)
            THEN COALESCE(SUM(TARGET_RECORD_COUNT), 0)
            ELSE NULL
        END,

        CASE
            WHEN COUNT(REJECTED_RECORD_COUNT) = COUNT(*)
            THEN COALESCE(SUM(REJECTED_RECORD_COUNT), 0)
            ELSE NULL
        END,

        CASE
            WHEN COUNT(NULL_KEY_COUNT) = COUNT(*)
            THEN COALESCE(SUM(NULL_KEY_COUNT), 0)
            ELSE NULL
        END,

        CASE
            WHEN COUNT(DUPLICATE_KEY_COUNT) = COUNT(*)
            THEN COALESCE(SUM(DUPLICATE_KEY_COUNT), 0)
            ELSE NULL
        END,

        MAX(GLUE_JOB_RUN_ID)

    INTO

        :V_REGISTERED_FILES,
        :V_DISTINCT_FILES,
        :V_FILES_PROCESSED,
        :V_FILES_FAILED,
        :V_FILES_PENDING,
        :V_INVALID_FILES,

        :V_SOURCE_RECORD_COUNT,
        :V_TARGET_RECORD_COUNT,
        :V_REJECTED_RECORD_COUNT,
        :V_NULL_KEY_COUNT,
        :V_DUPLICATE_KEY_COUNT,

        :V_GLUE_JOB_RUN_ID

    FROM HEALTHCARE_DEV.CONTROL.FILE_PROCESSING_CONTROL

    WHERE BATCH_ID = :P_BATCH_ID;


    -- ==============================================
    -- SECTION 6: Validate registered file count
    -- ==============================================

    IF (
        V_REGISTERED_FILES <> V_FILES_ELIGIBLE

        OR V_REGISTERED_FILES <> V_DISTINCT_FILES
    ) THEN

        RAISE E_FILE_COUNT_MISMATCH;

    END IF;


    -- ==============================================
    -- SECTION 7: Validate file registration and status
    -- ==============================================

    IF (V_INVALID_FILES > 0) THEN

        RAISE E_FILE_STATUS_INVALID;

    END IF;


    IF (V_FILES_PENDING > 0) THEN

        RAISE E_FILES_PENDING;

    END IF;


    -- Ensure every eligible file has reached
    -- a terminal processing status.

    IF (
        V_FILES_PROCESSED + V_FILES_FAILED
        <> V_FILES_ELIGIBLE
    ) THEN

        RAISE E_FILE_COUNT_MISMATCH;

    END IF;


    -- ==============================================
    -- SECTION 8: Determine final pipeline status
    -- ==============================================

    IF (V_FILES_FAILED = 0) THEN

        V_PIPELINE_STATUS := 'SUCCESS';

        V_PROCESSING_STAGE := 'COMPLETED';

        V_ERROR_MESSAGE := NULL;


    ELSEIF (
        V_FILES_PROCESSED = 0
        AND V_FILES_FAILED > 0
    ) THEN

        V_PIPELINE_STATUS := 'FAILED';

        V_PROCESSING_STAGE := 'FAILED';

        V_ERROR_MESSAGE :=
            'All eligible files failed. ' ||
            'Failed files: ' || V_FILES_FAILED ||
            '. Refer to FILE_PROCESSING_CONTROL.';


    ELSE

        V_PIPELINE_STATUS := 'PARTIAL_SUCCESS';

        V_PROCESSING_STAGE := 'COMPLETED_WITH_ERRORS';

        V_ERROR_MESSAGE :=
            'One or more files failed. ' ||
            'Successful files: ' || V_FILES_PROCESSED ||
            ' | Failed files: ' || V_FILES_FAILED ||
            '. Refer to FILE_PROCESSING_CONTROL.';

    END IF;


    -- ==============================================
    -- SECTION 9: Resolve batch-level Glue job run ID
    -- ==============================================

    -- A batch can contain multiple Glue job executions.
    -- Store the Glue run ID at batch level only when
    -- exactly one file is registered.

    IF (V_REGISTERED_FILES <> 1) THEN

        V_GLUE_JOB_RUN_ID := NULL;

    END IF;


    -- ==============================================
    -- SECTION 10: Update batch-level audit
    -- ==============================================

    UPDATE HEALTHCARE_DEV.CONTROL.PIPELINE_BATCH_LOG

    SET

        PIPELINE_STATUS = :V_PIPELINE_STATUS,

        PROCESSING_STAGE = :V_PROCESSING_STAGE,

        GLUE_JOB_RUN_ID = :V_GLUE_JOB_RUN_ID,

        FILES_PROCESSED = :V_FILES_PROCESSED,

        FILES_FAILED = :V_FILES_FAILED,

        SOURCE_RECORD_COUNT = :V_SOURCE_RECORD_COUNT,

        TARGET_RECORD_COUNT = :V_TARGET_RECORD_COUNT,

        REJECTED_RECORD_COUNT = :V_REJECTED_RECORD_COUNT,

        NULL_KEY_COUNT = :V_NULL_KEY_COUNT,

        DUPLICATE_KEY_COUNT = :V_DUPLICATE_KEY_COUNT,

        ERROR_MESSAGE = :V_ERROR_MESSAGE,

        END_TIMESTAMP = CURRENT_TIMESTAMP()

    WHERE CONFIG_ID = :P_CONFIG_ID

      AND BATCH_ID = :P_BATCH_ID

      AND ENVIRONMENT = 'DEV'

      AND DATA_LAYER = 'BRONZE'

      AND PIPELINE_STATUS = 'STARTED';


    V_UPDATED_COUNT := SQLROWCOUNT;


    IF (V_UPDATED_COUNT <> 1) THEN

        RAISE E_AUDIT_UPDATE_FAILED;

    END IF;


    -- ==============================================
    -- SECTION 11: Commit transaction
    -- ==============================================

    COMMIT;

    V_TRANSACTION_STARTED := FALSE;


    -- ==============================================
    -- SECTION 12: Return batch execution summary
    -- ==============================================

    RETURN

        V_PIPELINE_STATUS ||

        ' | CONFIG_ID: ' || P_CONFIG_ID ||

        ' | BATCH_ID: ' || P_BATCH_ID ||

        ' | DATA_LAYER: BRONZE' ||

        ' | LOAD_TYPE: ' || V_LOAD_TYPE ||

        ' | FILES_DISCOVERED: ' || V_FILES_DISCOVERED ||

        ' | FILES_ELIGIBLE: ' || V_FILES_ELIGIBLE ||

        ' | FILES_PROCESSED: ' || V_FILES_PROCESSED ||

        ' | FILES_SKIPPED: ' || V_FILES_SKIPPED ||

        ' | FILES_FAILED: ' || V_FILES_FAILED ||

        ' | SOURCE_RECORD_COUNT: ' ||
        COALESCE(TO_VARCHAR(V_SOURCE_RECORD_COUNT), 'UNKNOWN') ||

        ' | TARGET_RECORD_COUNT: ' ||
        COALESCE(TO_VARCHAR(V_TARGET_RECORD_COUNT), 'UNKNOWN') ||

        ' | REJECTED_RECORD_COUNT: ' ||
        COALESCE(TO_VARCHAR(V_REJECTED_RECORD_COUNT), 'UNKNOWN') ||

        ' | NULL_KEY_COUNT: ' ||
        COALESCE(TO_VARCHAR(V_NULL_KEY_COUNT), 'UNKNOWN') ||

        ' | DUPLICATE_KEY_COUNT: ' ||
        COALESCE(TO_VARCHAR(V_DUPLICATE_KEY_COUNT), 'UNKNOWN');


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