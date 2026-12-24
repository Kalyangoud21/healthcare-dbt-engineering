"""Batch-level dbt Cloud transformation orchestration."""

import argparse
import logging

from orchestration.dbt_cloud.dbt_cloud_client import (
    DbtCloudClient,
    DBT_SUCCESS,
    DBT_ERROR,
    DBT_CANCELLED
)

from scripts.snowflake.snowflake_connection import (
    get_snowflake_connection
)

logger = logging.getLogger(__name__)


def update_batch(connection, query, parameters):

    try:

        with connection.cursor() as cursor:

            cursor.execute("BEGIN")
            cursor.execute(query, parameters)

            if cursor.rowcount != 1:
                raise RuntimeError(
                    "Expected exactly one batch audit row to change"
                )

        connection.commit()

    except Exception:

        connection.rollback()
        raise


def get_batch(connection, batch_id):

    query = """
        SELECT
            PIPELINE_STATUS,
            DATA_LAYER,
            FILES_PROCESSED,
            TARGET_RECORD_COUNT,
            DBT_STATUS,
            DBT_RUN_ID
        FROM HEALTHCARE_DEV.CONTROL.PIPELINE_BATCH_LOG
        WHERE BATCH_ID = %s
          AND ENVIRONMENT = 'DEV'
    """

    with connection.cursor() as cursor:

        cursor.execute(query, (batch_id,))
        rows = cursor.fetchall()

    if len(rows) != 1:
        raise RuntimeError(
            "Expected exactly one registered DEV batch"
        )

    return rows[0]


def run_dbt_for_batch(connection, batch_id, client):

    (
        pipeline_status,
        data_layer,
        files_processed,
        target_record_count,
        dbt_status,
        run_id
    ) = get_batch(connection, batch_id)

    # Only successful Bronze batches are eligible.

    if pipeline_status != "SUCCESS":
        raise RuntimeError(
            "Bronze batch has not completed successfully"
        )

    if data_layer != "BRONZE":
        raise RuntimeError("Expected a Bronze batch")

    if not files_processed or not target_record_count:

        logger.info("No new Bronze data. Skipping dbt.")
        return None

    # Do not resubmit a successful transformation.

    if dbt_status == "SUCCESS":

        logger.info(
            "dbt already completed for batch: %s",
            batch_id
        )

        return run_id

    # A recorded run ID can be monitored without resubmission.

    if dbt_status == "RUNNING":

        if run_id is None:
            raise RuntimeError(
                "Missing dbt run ID. Reconciliation required."
            )

        logger.info(
            "Resuming monitoring for dbt run: %s",
            run_id
        )

    elif dbt_status is None and run_id is None:

        # Reserve the batch before making the external API call.

        update_batch(
            connection,
            """
            UPDATE HEALTHCARE_DEV.CONTROL.PIPELINE_BATCH_LOG
            SET
                DBT_STATUS = 'SUBMITTING',
                DBT_START_TIMESTAMP = CURRENT_TIMESTAMP(),
                DBT_END_TIMESTAMP = NULL,
                DBT_ERROR_MESSAGE = NULL
            WHERE BATCH_ID = %s
              AND ENVIRONMENT = 'DEV'
              AND DATA_LAYER = 'BRONZE'
              AND PIPELINE_STATUS = 'SUCCESS'
              AND FILES_PROCESSED > 0
              AND TARGET_RECORD_COUNT > 0
              AND DBT_STATUS IS NULL
              AND DBT_RUN_ID IS NULL
            """,
            (batch_id,)
        )

        # Submit once. Do not automatically retry an uncertain POST.

        run_id = client.trigger_job(batch_id)

        # Persist the run ID before monitoring.

        update_batch(
            connection,
            """
            UPDATE HEALTHCARE_DEV.CONTROL.PIPELINE_BATCH_LOG
            SET
                DBT_RUN_ID = %s,
                DBT_STATUS = 'RUNNING'
            WHERE BATCH_ID = %s
              AND DBT_STATUS = 'SUBMITTING'
              AND DBT_RUN_ID IS NULL
            """,
            (run_id, batch_id)
        )

    else:

        raise RuntimeError(
            f"dbt status {dbt_status} requires controlled "
            "reconciliation before another submission"
        )

    # Monitor the previously recorded dbt run ID.

    try:

        result = client.monitor_run(run_id)

    except Exception:

        # Confirm the actual external execution status.
        # If the API is unavailable, leave the batch RUNNING.

        result = client.get_run(run_id)

        if int(result["job_id"]) != int(client.job_id):
            raise RuntimeError("Unexpected dbt job identity")

        if int(result["status"]) not in (
            DBT_SUCCESS,
            DBT_ERROR,
            DBT_CANCELLED
        ):
            raise

    status_code = int(result["status"])

    status_mapping = {
        DBT_SUCCESS: "SUCCESS",
        DBT_ERROR: "FAILED",
        DBT_CANCELLED: "CANCELLED"
    }

    if status_code not in status_mapping:
        raise RuntimeError(
            "dbt run is not in a confirmed terminal state"
        )

    final_status = status_mapping[status_code]

    error_message = (
        None
        if final_status == "SUCCESS"
        else f"dbt run {run_id}: {final_status}"
    )

    update_batch(
        connection,
        """
        UPDATE HEALTHCARE_DEV.CONTROL.PIPELINE_BATCH_LOG
        SET
            DBT_STATUS = %s,
            DBT_END_TIMESTAMP = CURRENT_TIMESTAMP(),
            DBT_ERROR_MESSAGE = %s
        WHERE BATCH_ID = %s
          AND DBT_RUN_ID = %s
          AND DBT_STATUS = 'RUNNING'
        """,
        (
            final_status,
            error_message,
            batch_id,
            run_id
        )
    )

    logger.info(
        "Batch: %s | dbt run: %s | Status: %s",
        batch_id,
        run_id,
        final_status
    )

    if final_status != "SUCCESS":

        raise RuntimeError(
            f"dbt transformation completed with {final_status}"
        )

    return run_id


def main():

    parser = argparse.ArgumentParser(
        description="Execute or monitor dbt for a Bronze batch"
    )

    parser.add_argument("--batch-id", required=True)

    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s"
    )

    client = DbtCloudClient()
    connection = get_snowflake_connection()

    try:

        run_dbt_for_batch(
            connection,
            args.batch_id,
            client
        )

    finally:

        connection.close()


if __name__ == "__main__":
    main()