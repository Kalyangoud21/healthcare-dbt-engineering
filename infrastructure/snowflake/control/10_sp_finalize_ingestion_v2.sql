CREATE OR REPLACE PROCEDURE
    HEALTHCARE_DEV.CONTROL.SP_FINALIZE_INGESTION(
        P_CONFIG_ID NUMBER,
        P_BATCH_ID VARCHAR,
        P_FILE_ID VARCHAR,
        P_GLUE_JOB_RUN_ID VARCHAR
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
    V_WRITE_MODE            VARCHAR;
    V_EXPECTED_COUNT        NUMBER;
    V_VALIDATE_NULLS        BOOLEAN;
    V_VALIDATE_DUPLICATES   BOOLEAN;

    -- Dynamic table names
    V_TARGET_TABLE          VARCHAR;
    V_STAGING_TABLE         VARCHAR;

    -- Metadata-driven mapping variables
    V_COLUMN_LIST           VARCHAR;
    V_BUSINESS_KEY_LIST     VARCHAR;
    V_NULL_CONDITION        VARCHAR;
    V_SQL                   VARCHAR;
    V_RESULT                RESULTSET;

    -- Mapping validation variables
    V_MAPPING_COUNT         NUMBER;
    V_DISTINCT_COLUMNS      NUMBER;
    V_INVALID_COLUMNS       NUMBER;
    V_KEY_COUNT             NUMBER;
    V_RESOLVED_KEY_COUNT    NUMBER;

    -- Execution identity variables
    V_BATCH_ID              VARCHAR;
    V_FILE_ID               VARCHAR;
    V_GLUE_JOB_RUN_ID       VARCHAR;
    V_LOAD_TYPE             VARCHAR;
    V_SOURCE_FILE           VARCHAR;

    -- Validation and reconciliation variables
    V_STAGE_GROUP_COUNT     NUMBER;
    V_CONTROL_COUNT         NUMBER;
    V_SOURCE_COUNT          NUMBER;
    V_TARGET_COUNT          NUMBER;
    V_EXISTING_COUNT        NUMBER;
    V_NULL_COUNT            NUMBER DEFAULT 0;
    V_DUPLICATE_COUNT       NUMBER DEFAULT 0;
    V_UPDATED_COUNT         NUMBER;
    V_DELETED_COUNT         NUMBER;

    -- Transaction control
    V_TRANSACTION_STARTED   BOOLEAN DEFAULT FALSE;

    -- Custom exceptions
    E_CONFIG_INVALID EXCEPTION
        (-20001, 'Invalid ingestion configuration');

    E_MAPPING_INVALID EXCEPTION
        (-20002, 'Invalid column or business key mapping');

    E_STAGE_INVALID EXCEPTION
        (-20003, 'Empty or invalid staging data');

    E_CONTROL_INVALID EXCEPTION
        (-20004, 'Invalid batch or file registration');

    E_COUNT_MISMATCH EXCEPTION
        (-20005, 'Source record count mismatch');

    E_NULL_KEYS EXCEPTION
        (-20006, 'Null business keys detected');

    E_DUPLICATE_KEYS EXCEPTION
        (-20007, 'Duplicate business keys detected');

    E_FILE_EXISTS EXCEPTION
        (-20008, 'File already exists in Bronze');

    E_RECONCILIATION EXCEPTION
        (-20009, 'Source and target reconciliation failed');

    E_STAGE_CLEANUP_FAILED EXCEPTION
        (-20010, 'Staging cleanup record count mismatch');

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
        OR P_GLUE_JOB_RUN_ID IS NULL
        OR TRIM(P_BATCH_ID) = ''
        OR TRIM(P_FILE_ID) = ''
        OR TRIM(P_GLUE_JOB_RUN_ID) = ''
    ) THEN

        RAISE E_CONTROL_INVALID;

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


    SELECT
        TARGET_DATABASE,
        TARGET_SCHEMA,
        TARGET_TABLE,
        STAGING_SCHEMA,
        STAGING_TABLE,
        WRITE_MODE,
        EXPECTED_FULL_COUNT,
        VALIDATE_NULL_KEYS,
        VALIDATE_DUPLICATE_KEYS

    INTO
        :V_TARGET_DATABASE,
        :V_TARGET_SCHEMA,
        :V_TARGET_TABLE_NAME,
        :V_STAGING_SCHEMA,
        :V_STAGING_TABLE_NAME,
        :V_WRITE_MODE,
        :V_EXPECTED_COUNT,
        :V_VALIDATE_NULLS,
        :V_VALIDATE_DUPLICATES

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


    -- ==============================================
    -- SECTION 4: Validate column mapping
    -- ==============================================

    SELECT
        COUNT(*),

        COUNT(
            DISTINCT F.VALUE:target_column::VARCHAR
        ),

        COUNT_IF(
            NOT REGEXP_LIKE(
                COALESCE(
                    F.VALUE:target_column::VARCHAR,
                    ''
                ),
                '^[A-Z_][A-Z0-9_]*$'
            )

            OR F.VALUE:target_column::VARCHAR IN (
                'FILE_ID',
                'BATCH_ID',
                'GLUE_JOB_RUN_ID',
                'SOURCE_FILE',
                'LOAD_TYPE',
                'INGESTION_TIMESTAMP'
            )
        )

    INTO
        :V_MAPPING_COUNT,
        :V_DISTINCT_COLUMNS,
        :V_INVALID_COLUMNS

    FROM HEALTHCARE_DEV.CONTROL.INGESTION_CONFIG C,
        LATERAL FLATTEN(
            INPUT => C.COLUMN_MAPPING
        ) F

    WHERE C.CONFIG_ID = :P_CONFIG_ID;


    IF (
        V_MAPPING_COUNT = 0
        OR V_MAPPING_COUNT <> V_DISTINCT_COLUMNS
        OR COALESCE(V_INVALID_COLUMNS, 0) > 0
    ) THEN

        RAISE E_MAPPING_INVALID;

    END IF;


    -- Generate ordered target column list

    SELECT
        LISTAGG(
            '"' || F.VALUE:target_column::VARCHAR || '"',
            ', '
        )
        WITHIN GROUP (
            ORDER BY F.VALUE:ordinal::NUMBER
        )

    INTO :V_COLUMN_LIST

    FROM HEALTHCARE_DEV.CONTROL.INGESTION_CONFIG C,
        LATERAL FLATTEN(
            INPUT => C.COLUMN_MAPPING
        ) F

    WHERE C.CONFIG_ID = :P_CONFIG_ID;


    -- Append ingestion metadata columns

    V_COLUMN_LIST :=
        V_COLUMN_LIST ||
        ', FILE_ID' ||
        ', BATCH_ID' ||
        ', GLUE_JOB_RUN_ID' ||
        ', SOURCE_FILE' ||
        ', LOAD_TYPE' ||
        ', INGESTION_TIMESTAMP';


    -- ==============================================
    -- SECTION 5: Resolve business keys
    -- ==============================================

    SELECT COUNT(*)

    INTO :V_KEY_COUNT

    FROM HEALTHCARE_DEV.CONTROL.INGESTION_CONFIG C,
        LATERAL FLATTEN(
            INPUT => C.BUSINESS_KEYS
        ) K

    WHERE C.CONFIG_ID = :P_CONFIG_ID;


    SELECT
        COUNT(*),

        LISTAGG(
            '"' || M.VALUE:target_column::VARCHAR || '"',
            ', '
        )
        WITHIN GROUP (
            ORDER BY K.INDEX
        ),

        LISTAGG(
            '"' || M.VALUE:target_column::VARCHAR ||
            '" IS NULL',
            ' OR '
        )
        WITHIN GROUP (
            ORDER BY K.INDEX
        )

    INTO
        :V_RESOLVED_KEY_COUNT,
        :V_BUSINESS_KEY_LIST,
        :V_NULL_CONDITION

    FROM HEALTHCARE_DEV.CONTROL.INGESTION_CONFIG C,

        LATERAL FLATTEN(
            INPUT => C.BUSINESS_KEYS
        ) K,

        LATERAL FLATTEN(
            INPUT => C.COLUMN_MAPPING
        ) M

    WHERE C.CONFIG_ID = :P_CONFIG_ID

      AND K.VALUE::VARCHAR =
          M.VALUE:source_column::VARCHAR;


    IF (
        V_KEY_COUNT = 0
        OR V_KEY_COUNT <> V_RESOLVED_KEY_COUNT
    ) THEN

        RAISE E_MAPPING_INVALID;

    END IF;


    -- ==============================================
    -- SECTION 6: Validate staging data
    -- ==============================================

    -- Only one file execution is allowed in the
    -- staging table at a time.

    SELECT COUNT(*)

    INTO :V_STAGE_GROUP_COUNT

    FROM (
        SELECT
            BATCH_ID,
            FILE_ID,
            GLUE_JOB_RUN_ID,
            LOAD_TYPE,
            SOURCE_FILE

        FROM IDENTIFIER(:V_STAGING_TABLE)

        GROUP BY 1, 2, 3, 4, 5
    );


    IF (V_STAGE_GROUP_COUNT <> 1) THEN

        RAISE E_STAGE_INVALID;

    END IF;


    -- Retrieve current staging execution details

    SELECT
        BATCH_ID,
        FILE_ID,
        GLUE_JOB_RUN_ID,
        LOAD_TYPE,
        SOURCE_FILE,
        COUNT(*)

    INTO
        :V_BATCH_ID,
        :V_FILE_ID,
        :V_GLUE_JOB_RUN_ID,
        :V_LOAD_TYPE,
        :V_SOURCE_FILE,
        :V_SOURCE_COUNT

    FROM IDENTIFIER(:V_STAGING_TABLE)

    GROUP BY 1, 2, 3, 4, 5;


    -- Validate mandatory staging metadata

    IF (
        V_BATCH_ID IS NULL

        OR V_FILE_ID IS NULL

        OR V_GLUE_JOB_RUN_ID IS NULL

        OR V_SOURCE_FILE IS NULL

        OR COALESCE(V_LOAD_TYPE, '')
            NOT IN ('FULL', 'INCREMENTAL')
    ) THEN

        RAISE E_STAGE_INVALID;

    END IF;


    -- Validate staging data against runtime parameters

    IF (
        V_BATCH_ID <> P_BATCH_ID

        OR V_FILE_ID <> P_FILE_ID

        OR V_GLUE_JOB_RUN_ID <> P_GLUE_JOB_RUN_ID
    ) THEN

        RAISE E_STAGE_INVALID;

    END IF;


    -- ==============================================
    -- SECTION 7: Validate batch and file registration
    -- ==============================================

    SELECT COUNT(*)

    INTO :V_CONTROL_COUNT

    FROM HEALTHCARE_DEV.CONTROL.FILE_PROCESSING_CONTROL F

    INNER JOIN HEALTHCARE_DEV.CONTROL.PIPELINE_BATCH_LOG B

        ON F.BATCH_ID = B.BATCH_ID

       AND F.CONFIG_ID = B.CONFIG_ID

    WHERE F.CONFIG_ID = :P_CONFIG_ID

      AND F.BATCH_ID = :P_BATCH_ID

      AND F.FILE_ID = :P_FILE_ID

      AND F.SOURCE_FILE = :V_SOURCE_FILE

      AND F.LOAD_TYPE = :V_LOAD_TYPE

      AND B.LOAD_TYPE = :V_LOAD_TYPE

      AND F.PROCESSING_STATUS = 'PROCESSING'

      AND F.PROCESSING_STAGE = 'STAGING_LOAD'

      AND B.PIPELINE_STATUS = 'STARTED'

      AND B.DATA_LAYER = 'BRONZE'

      AND B.ENVIRONMENT = 'DEV'

      AND (
          F.GLUE_JOB_RUN_ID IS NULL
          OR F.GLUE_JOB_RUN_ID = :P_GLUE_JOB_RUN_ID
      );


    IF (V_CONTROL_COUNT <> 1) THEN

        RAISE E_CONTROL_INVALID;

    END IF;


    -- ==============================================
    -- SECTION 8: Validate FULL load record count
    -- ==============================================

    IF (
        V_LOAD_TYPE = 'FULL'

        AND (
            V_EXPECTED_COUNT IS NULL

            OR V_SOURCE_COUNT <> V_EXPECTED_COUNT
        )
    ) THEN

        RAISE E_COUNT_MISMATCH;

    END IF;


    -- ==============================================
    -- SECTION 9: Validate null business keys
    -- ==============================================

    V_SQL :=
        'SELECT COUNT(*) AS NULL_COUNT ' ||

        'FROM ' || V_STAGING_TABLE ||

        ' WHERE BATCH_ID = ? ' ||

        ' AND FILE_ID = ? ' ||

        ' AND GLUE_JOB_RUN_ID = ? ' ||

        ' AND (' || V_NULL_CONDITION || ')';


    V_RESULT := (

        EXECUTE IMMEDIATE :V_SQL

        USING (
            V_BATCH_ID,
            V_FILE_ID,
            V_GLUE_JOB_RUN_ID
        )
    );


    FOR REC IN V_RESULT DO

        V_NULL_COUNT := REC.NULL_COUNT;

    END FOR;


    IF (
        V_VALIDATE_NULLS = TRUE

        AND V_NULL_COUNT > 0
    ) THEN

        RAISE E_NULL_KEYS;

    END IF;


    -- ==============================================
    -- SECTION 10: Validate duplicate business keys
    -- ==============================================

    V_SQL :=
        'SELECT COALESCE(SUM(RECORD_COUNT - 1), 0) ' ||

        ' AS DUPLICATE_COUNT FROM (' ||

        ' SELECT COUNT(*) AS RECORD_COUNT ' ||

        ' FROM ' || V_STAGING_TABLE ||

        ' WHERE BATCH_ID = ? ' ||

        ' AND FILE_ID = ? ' ||

        ' AND GLUE_JOB_RUN_ID = ? ' ||

        ' GROUP BY ' || V_BUSINESS_KEY_LIST ||

        ' HAVING COUNT(*) > 1)';


    V_RESULT := (

        EXECUTE IMMEDIATE :V_SQL

        USING (
            V_BATCH_ID,
            V_FILE_ID,
            V_GLUE_JOB_RUN_ID
        )
    );


    FOR REC IN V_RESULT DO

        V_DUPLICATE_COUNT := REC.DUPLICATE_COUNT;

    END FOR;


    IF (
        V_VALIDATE_DUPLICATES = TRUE

        AND V_DUPLICATE_COUNT > 0
    ) THEN

        RAISE E_DUPLICATE_KEYS;

    END IF;


    -- ==============================================
    -- SECTION 11: Prevent duplicate file ingestion
    -- ==============================================

    SELECT COUNT(*)

    INTO :V_EXISTING_COUNT

    FROM IDENTIFIER(:V_TARGET_TABLE)

    WHERE FILE_ID = :V_FILE_ID;


    IF (V_EXISTING_COUNT > 0) THEN

        RAISE E_FILE_EXISTS;

    END IF;


    -- ==============================================
    -- SECTION 12: Insert staging data into Bronze
    -- ==============================================

    V_SQL :=
        'INSERT INTO ' || V_TARGET_TABLE ||

        ' (' || V_COLUMN_LIST || ') ' ||

        ' SELECT ' || V_COLUMN_LIST ||

        ' FROM ' || V_STAGING_TABLE ||

        ' WHERE BATCH_ID = ? ' ||

        ' AND FILE_ID = ? ' ||

        ' AND GLUE_JOB_RUN_ID = ?';


    EXECUTE IMMEDIATE :V_SQL

    USING (
        V_BATCH_ID,
        V_FILE_ID,
        V_GLUE_JOB_RUN_ID
    );


    -- ==============================================
    -- SECTION 13: Source-to-target reconciliation
    -- ==============================================

    SELECT COUNT(*)

    INTO :V_TARGET_COUNT

    FROM IDENTIFIER(:V_TARGET_TABLE)

    WHERE BATCH_ID = :V_BATCH_ID

      AND FILE_ID = :V_FILE_ID

      AND GLUE_JOB_RUN_ID = :V_GLUE_JOB_RUN_ID;


    IF (V_SOURCE_COUNT <> V_TARGET_COUNT) THEN

        RAISE E_RECONCILIATION;

    END IF;


    -- ==============================================
    -- SECTION 14: Update file-level audit information
    -- ==============================================

    UPDATE HEALTHCARE_DEV.CONTROL.FILE_PROCESSING_CONTROL

    SET
        PROCESSING_STATUS = 'SUCCESS',

        PROCESSING_STAGE = 'COMPLETED',

        GLUE_JOB_RUN_ID = :V_GLUE_JOB_RUN_ID,

        SOURCE_RECORD_COUNT = :V_SOURCE_COUNT,

        TARGET_RECORD_COUNT = :V_TARGET_COUNT,

        REJECTED_RECORD_COUNT = 0,

        NULL_KEY_COUNT = :V_NULL_COUNT,

        DUPLICATE_KEY_COUNT = :V_DUPLICATE_COUNT,

        ERROR_MESSAGE = NULL,

        END_TIMESTAMP = CURRENT_TIMESTAMP(),

        UPDATED_TIMESTAMP = CURRENT_TIMESTAMP()

    WHERE CONFIG_ID = :P_CONFIG_ID

      AND BATCH_ID = :P_BATCH_ID

      AND FILE_ID = :P_FILE_ID

      AND PROCESSING_STATUS = 'PROCESSING'

      AND PROCESSING_STAGE = 'STAGING_LOAD';


    V_UPDATED_COUNT := SQLROWCOUNT;


    IF (V_UPDATED_COUNT <> 1) THEN

        RAISE E_CONTROL_INVALID;

    END IF;


    -- IMPORTANT:
    -- Do not mark PIPELINE_BATCH_LOG as SUCCESS here.
    --
    -- Batch finalization will be handled separately
    -- after all eligible files reach a terminal status.


    -- ==============================================
    -- SECTION 15: Clean up staging records
    -- ==============================================

    DELETE FROM IDENTIFIER(:V_STAGING_TABLE)

    WHERE BATCH_ID = :V_BATCH_ID

      AND FILE_ID = :V_FILE_ID

      AND GLUE_JOB_RUN_ID = :V_GLUE_JOB_RUN_ID;


    V_DELETED_COUNT := SQLROWCOUNT;


    IF (V_DELETED_COUNT <> V_SOURCE_COUNT) THEN

        RAISE E_STAGE_CLEANUP_FAILED;

    END IF;


    -- ==============================================
    -- SECTION 16: Commit transaction
    -- ==============================================

    COMMIT;

    V_TRANSACTION_STARTED := FALSE;


    -- ==============================================
    -- SECTION 17: Return execution summary
    -- ==============================================

    RETURN

        'SUCCESS | CONFIG_ID: ' || P_CONFIG_ID ||

        ' | BATCH_ID: ' || V_BATCH_ID ||

        ' | FILE_ID: ' || V_FILE_ID ||

        ' | GLUE_JOB_RUN_ID: ' || V_GLUE_JOB_RUN_ID ||

        ' | LOAD_TYPE: ' || V_LOAD_TYPE ||

        ' | TARGET: ' || V_TARGET_TABLE ||

        ' | SOURCE_COUNT: ' || V_SOURCE_COUNT ||

        ' | TARGET_COUNT: ' || V_TARGET_COUNT ||

        ' | NULL_KEY_COUNT: ' || V_NULL_COUNT ||

        ' | DUPLICATE_KEY_COUNT: ' || V_DUPLICATE_COUNT ||

        ' | STAGING_DELETED_COUNT: ' || V_DELETED_COUNT;


-- ==============================================
-- SECTION 18: Exception handling
-- ==============================================

EXCEPTION

    WHEN OTHER THEN

        IF (V_TRANSACTION_STARTED) THEN

            ROLLBACK;

        END IF;

        RAISE;

END;

$$;


-- ==============================================
-- SECTION 19: Grant procedure usage
-- ==============================================

GRANT USAGE ON PROCEDURE
    HEALTHCARE_DEV.CONTROL.SP_FINALIZE_INGESTION(
        NUMBER,
        VARCHAR,
        VARCHAR,
        VARCHAR
    )
TO ROLE GLUE_DEV_ROLE;