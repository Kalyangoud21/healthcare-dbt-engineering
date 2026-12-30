"""
Healthcare Data Engineering Project
Generic Metadata-Driven Ingestion Framework

Module: AWS Glue and Snowflake Orchestration
Environment: DEV
"""

import argparse
import logging
import json
import hashlib
import uuid
import time
import ast
import re
from botocore.config import Config

import boto3
from snowflake.connector import DictCursor
from urllib.parse import urlparse

from scripts.snowflake.snowflake_connection import (
    get_snowflake_connection
)


# ============================================================
# 1. Framework configuration
# ============================================================

AWS_REGION = "us-east-2"
EXPECTED_AWS_ACCOUNT = "277659481370"

EXPECTED_SNOWFLAKE_USER = "SVC_GLUE_DEV"
EXPECTED_SNOWFLAKE_ROLE = "GLUE_DEV_ROLE"
EXPECTED_SNOWFLAKE_DATABASE = "HEALTHCARE_DEV"
GLUE_JOB_NAME = "healthcare-dev-metadata-driven-ingestion"


# ============================================================
# 2. Logging configuration
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger(__name__)


# ============================================================
# 3. Runtime arguments
# ============================================================

def parse_arguments():

    parser = argparse.ArgumentParser(
        description="Metadata-driven ingestion framework"
    )

    parser.add_argument(
        "--environment",
        choices=["DEV"],
        default="DEV"
    )

    parser.add_argument(
        "--config-id",
        type=int,
        required=True
    )

    parser.add_argument(
        "--load-type",
        type=str.upper,
        choices=["FULL", "INCREMENTAL"],
        required=True
    )

    parser.add_argument(
        "--resume-batch-id",
        type=str,
        default=None,
        help="Resume an existing registered ingestion batch"
    )

    parser.add_argument(
        "--execute",
        action="store_true",
        help="Enable batch registration and sequential ingestion"
    )

    parser.add_argument(
        "--run-dbt",
        action="store_true",
        help="Trigger dbt Cloud after successful Bronze ingestion"
    )

    args = parser.parse_args()

    # Validate configuration ID

    if args.config_id <= 0:

        parser.error(
            "--config-id must be positive"
        )

    # Validate batch ID format

    if args.resume_batch_id is not None:

        try:

            args.resume_batch_id = str(
                uuid.UUID(args.resume_batch_id)
            )

        except ValueError:

            parser.error(
                "--resume-batch-id must be a valid UUID"
            )

    return args
# ============================================================
# 4. AWS session initialization
# ============================================================

def initialize_aws_session():

    session = boto3.Session(
        region_name=AWS_REGION
    )

    sts_client = session.client("sts")

    identity = sts_client.get_caller_identity()

    if identity["Account"] != EXPECTED_AWS_ACCOUNT:
        raise RuntimeError(
            "Unexpected AWS account. Execution stopped."
        )

    if identity["Arn"].endswith(":root"):
        raise RuntimeError(
            "Root credentials are not permitted."
        )

    logger.info(
        "AWS authentication successful"
    )

    logger.info(
        "AWS account: %s",
        identity["Account"]
    )

    logger.info(
        "AWS region: %s",
        AWS_REGION
    )

    return session


# ============================================================
# 5. Snowflake session validation
# ============================================================

def validate_snowflake_session(connection):

    with connection.cursor() as cursor:

        cursor.execute(
            "USE SECONDARY ROLES NONE"
        )

        cursor.execute("""
            SELECT
                CURRENT_USER(),
                CURRENT_ROLE(),
                CURRENT_WAREHOUSE(),
                CURRENT_DATABASE(),
                CURRENT_SCHEMA()
        """)

        user, role, warehouse, database, schema = (
            cursor.fetchone()
        )

        if (
            user != EXPECTED_SNOWFLAKE_USER
            or role != EXPECTED_SNOWFLAKE_ROLE
            or database != EXPECTED_SNOWFLAKE_DATABASE
            or warehouse != "DEV_WH"
            or schema != "CONTROL"
        ):
            raise RuntimeError(
                "Unexpected Snowflake session context."
            )

        logger.info(
            "Snowflake authentication successful"
        )

        logger.info("Snowflake user: %s", user)
        logger.info("Snowflake role: %s", role)
        logger.info("Warehouse: %s", warehouse)
        logger.info("Database: %s", database)
        logger.info("Schema: %s", schema)


# ============================================================
# 6. Retrieve ingestion configuration
# ============================================================

def get_ingestion_config(connection, config_id):

    query = """
        SELECT
            CONFIG_ID,
            SOURCE_SYSTEM,
            SOURCE_ENTITY,
            FULL_LOAD_PATH,
            INCREMENTAL_LOAD_PATH,
            FILE_FORMAT,
            COMPRESSION_TYPE,
            HAS_HEADER,
            FIELD_DELIMITER,
            TARGET_DATABASE,
            TARGET_SCHEMA,
            TARGET_TABLE,
            STAGING_SCHEMA,
            STAGING_TABLE,
            DEFAULT_LOAD_TYPE,
            WRITE_MODE,
            COLUMN_MAPPING,
            BUSINESS_KEYS,
            EXPECTED_FULL_COUNT,
            VALIDATE_NULL_KEYS,
            VALIDATE_DUPLICATE_KEYS,
            EXECUTION_PRIORITY,
            IS_ENABLED
        FROM HEALTHCARE_DEV.CONTROL.INGESTION_CONFIG
        WHERE CONFIG_ID = %s
          AND IS_ENABLED = TRUE
    """

    with connection.cursor(DictCursor) as cursor:

        cursor.execute(query, (config_id,))

        records = cursor.fetchall()

    if not records:
        raise ValueError(
            f"No enabled ingestion configuration "
            f"found for CONFIG_ID={config_id}"
        )

    if len(records) != 1:
        raise ValueError(
            f"Multiple configurations found "
            f"for CONFIG_ID={config_id}"
        )

    config = records[0]

    # Convert Snowflake VARIANT values
    # into native Python objects.

    for field in ("COLUMN_MAPPING", "BUSINESS_KEYS"):

        if isinstance(config[field], str):
            config[field] = json.loads(config[field])

        if not isinstance(config[field], list):
            raise ValueError(
                f"{field} must be a JSON array"
            )

        if not config[field]:
            raise ValueError(
                f"{field} cannot be empty"
            )

    logger.info(
        "Ingestion configuration retrieved successfully"
    )

    return config


# ============================================================
# 7. Validate ingestion configuration
# ============================================================

def validate_ingestion_config(config, load_type):

    if config["TARGET_DATABASE"] != "HEALTHCARE_DEV":
        raise ValueError(
            "Target database must be HEALTHCARE_DEV"
        )

    if config["TARGET_SCHEMA"] != "BRONZE":
        raise ValueError(
            "Target schema must be BRONZE"
        )

    if config["WRITE_MODE"] != "APPEND":
        raise ValueError(
            "Only APPEND mode is currently supported"
        )

    if config["FILE_FORMAT"] != "CSV":
        raise ValueError(
            "Only CSV files are currently supported"
        )

    if config["COMPRESSION_TYPE"] != "GZIP":
        raise ValueError(
            "Only GZIP compression is currently supported"
        )

    if load_type == "FULL":

        source_path = config["FULL_LOAD_PATH"]

    elif load_type == "INCREMENTAL":

        source_path = config["INCREMENTAL_LOAD_PATH"]

    else:

        raise ValueError(
            f"Unsupported load type: {load_type}"
        )

    if not source_path:
        raise ValueError(
            f"Source path is missing for {load_type}"
        )

    allowed_prefix = (
        "s3://healthcare-de-dev-kalyan-2026/landing/"
    )

    if not source_path.startswith(allowed_prefix):
        raise ValueError(
            "Source path is outside the approved DEV landing area"
        )

    expected_count = config["EXPECTED_FULL_COUNT"]

    if load_type == "FULL":
        if expected_count is not None and expected_count < 0:
            raise ValueError(
                "Expected full record count cannot be negative"
            )

    logger.info(
        "Ingestion configuration validation passed"
    )

    return source_path


# ============================================================
# 8. Display ingestion configuration
# ============================================================

def log_ingestion_config(config, source_path, load_type):

    logger.info("=" * 60)
    logger.info("INGESTION CONFIGURATION")
    logger.info("=" * 60)

    logger.info(
        "Config ID: %s", config["CONFIG_ID"]
    )

    logger.info(
        "Source system: %s", config["SOURCE_SYSTEM"]
    )

    logger.info(
        "Source entity: %s", config["SOURCE_ENTITY"]
    )

    logger.info("Load type: %s", load_type)

    logger.info("Source path: %s", source_path)

    logger.info(
        "File format: %s", config["FILE_FORMAT"]
    )

    logger.info(
        "Compression: %s", config["COMPRESSION_TYPE"]
    )

    logger.info(
        "Target: %s.%s.%s",
        config["TARGET_DATABASE"],
        config["TARGET_SCHEMA"],
        config["TARGET_TABLE"]
    )

    logger.info(
        "Write mode: %s", config["WRITE_MODE"]
    )

    logger.info(
        "Business keys: %s", config["BUSINESS_KEYS"]
    )

    logger.info(
        "Mapped columns: %s",
        len(config["COLUMN_MAPPING"])
    )

    logger.info(
        "Validate null keys: %s",
        config["VALIDATE_NULL_KEYS"]
    )

    logger.info(
        "Validate duplicate keys: %s",
        config["VALIDATE_DUPLICATE_KEYS"]
    )

    if load_type == "FULL":

        logger.info(
            "Expected record count: %s",
            config["EXPECTED_FULL_COUNT"]
        )

    else:

        logger.info(
            "Expected record count: Dynamic"
        )

    logger.info("=" * 60)


# ============================================================
# 9. Parse S3 source path
# ============================================================

def parse_s3_path(source_path):

    parsed = urlparse(source_path)

    if (
        parsed.scheme != "s3"
        or not parsed.netloc
        or parsed.query
        or parsed.fragment
    ):
        raise ValueError(
            f"Invalid S3 path: {source_path}"
        )

    bucket = parsed.netloc
    key = parsed.path.lstrip("/")

    if bucket != "healthcare-de-dev-kalyan-2026":
        raise ValueError(
            "Unexpected S3 bucket"
        )

    if not key.startswith("landing/"):
        raise ValueError(
            "Source must be inside the landing area"
        )

    return bucket, key


# ============================================================
# 10. Retrieve S3 file metadata
# ============================================================

def get_s3_file_metadata(s3_client, bucket, key):

    response = s3_client.head_object(
        Bucket=bucket,
        Key=key,
        ExpectedBucketOwner=EXPECTED_AWS_ACCOUNT
    )

    file_size = response["ContentLength"]

    if file_size <= 0:
        raise ValueError(
            f"Empty source file: {key}"
        )

    version_id = response.get("VersionId")

    if not version_id or version_id == "null":
        raise ValueError(
            f"Source file does not have a valid version: {key}"
        )

    return {
        "bucket": bucket,
        "key": key,
        "source_file": f"s3://{bucket}/{key}",
        "file_name": key.rsplit("/", 1)[-1],
        "file_size_bytes": file_size,
        "etag": response.get("ETag", "").strip('"'),
        "version_id": version_id,
        "last_modified": response["LastModified"]
    }


# ============================================================
# 11. Discover source files
# ============================================================

def discover_source_files(
    s3_client,
    source_path,
    load_type
):

    bucket, key = parse_s3_path(source_path)

    discovered_files = []

    if load_type == "FULL":

        logger.info(
            "Discovering FULL load source file"
        )

        if not key.endswith(".csv.gz"):
            raise ValueError(
                "FULL load requires a CSV.GZ source file"
            )

        file_metadata = get_s3_file_metadata(
            s3_client,
            bucket,
            key
        )

        discovered_files.append(file_metadata)

    elif load_type == "INCREMENTAL":

        logger.info(
            "Discovering INCREMENTAL source files"
        )

        if not key.endswith("/"):
            raise ValueError(
                "Incremental source must be an S3 prefix"
            )

        paginator = s3_client.get_paginator(
            "list_objects_v2"
        )

        pages = paginator.paginate(
            Bucket=bucket,
            Prefix=key,
            ExpectedBucketOwner=EXPECTED_AWS_ACCOUNT
        )

        for page in pages:

            for item in page.get("Contents", []):

                object_key = item["Key"]

                # Ignore S3 folder placeholders
                if object_key.endswith("/"):
                    continue

                # Ignore unsupported file formats
                if not object_key.endswith(".csv.gz"):

                    logger.warning(
                        "Skipping unsupported file: %s",
                        object_key
                    )

                    continue

                file_metadata = get_s3_file_metadata(
                    s3_client,
                    bucket,
                    object_key
                )

                discovered_files.append(
                    file_metadata
                )

    else:

        raise ValueError(
            f"Unsupported load type: {load_type}"
        )

    discovered_files.sort(
        key=lambda file: file["key"]
    )

    logger.info(
        "Total source files discovered: %s",
        len(discovered_files)
    )

    return discovered_files


# ============================================================
# 12. Display discovered files
# ============================================================

def log_discovered_files(discovered_files):

    logger.info("=" * 60)
    logger.info("DISCOVERED SOURCE FILES")
    logger.info("=" * 60)

    if not discovered_files:

        logger.info(
            "No eligible source files available"
        )

        return

    total_size = 0

    for index, file in enumerate(
        discovered_files,
        start=1
    ):

        logger.info("File number: %s", index)

        logger.info(
            "File name: %s",
            file["file_name"]
        )

        logger.info(
            "Source path: %s",
            file["source_file"]
        )

        logger.info(
            "File size: %s bytes",
            file["file_size_bytes"]
        )

        logger.info(
            "S3 version ID: %s",
            file["version_id"]
        )

        logger.info(
            "Last modified: %s",
            file["last_modified"]
        )

        total_size += file["file_size_bytes"]

    logger.info(
        "Total files: %s",
        len(discovered_files)
    )

    logger.info(
        "Total source size: %s bytes",
        total_size
    )

    logger.info("=" * 60)


# ============================================================
# 13. Calculate source file checksum
# ============================================================

def calculate_file_checksum(s3_client, file_metadata):

    sha256_hash = hashlib.sha256()

    response = s3_client.get_object(
        Bucket=file_metadata["bucket"],
        Key=file_metadata["key"],
        VersionId=file_metadata["version_id"],
        ExpectedBucketOwner=EXPECTED_AWS_ACCOUNT
    )

    body = response["Body"]

    bytes_read = 0

    try:

        if response.get("VersionId") != file_metadata["version_id"]:
            raise RuntimeError(
                "Unexpected S3 object version"
            )

        for chunk in body.iter_chunks(
            chunk_size=1024 * 1024
        ):

            if chunk:

                sha256_hash.update(chunk)

                bytes_read += len(chunk)

    finally:

        body.close()

    if bytes_read != file_metadata["file_size_bytes"]:

        raise RuntimeError(
            "Source file size validation failed"
        )

    checksum = sha256_hash.hexdigest()

    logger.info(
        "File checksum calculated: %s",
        checksum
    )

    return checksum


# ============================================================
# 14. Generate deterministic file identity
# ============================================================

def generate_file_id(config_id, file_metadata):

    identity = {
        "config_id": int(config_id),
        "bucket": file_metadata["bucket"],
        "key": file_metadata["key"],
        "version_id": file_metadata["version_id"]
    }

    identity_string = json.dumps(
        identity,
        sort_keys=True,
        separators=(",", ":")
    )

    file_id = hashlib.sha256(
        identity_string.encode("utf-8")
    ).hexdigest()

    logger.info(
        "Generated file ID: %s",
        file_id
    )

    return file_id


# ============================================================
# 15. Retrieve existing file processing history
# ============================================================

def get_file_processing_history(
    connection,
    config_id,
    file_id
):

    query = """
        SELECT
            FILE_ID,
            CONFIG_ID,
            BATCH_ID,
            FILE_CHECKSUM,
            PROCESSING_STATUS,
            PROCESSING_STAGE,
            RETRY_COUNT,
            SOURCE_RECORD_COUNT,
            TARGET_RECORD_COUNT
        FROM HEALTHCARE_DEV.CONTROL.FILE_PROCESSING_CONTROL
        WHERE CONFIG_ID = %s
          AND FILE_ID = %s
    """

    with connection.cursor(DictCursor) as cursor:

        cursor.execute(
            query,
            (config_id, file_id)
        )

        records = cursor.fetchall()

    if len(records) > 1:

        raise RuntimeError(
            f"Duplicate file control records "
            f"found for FILE_ID={file_id}"
        )

    if not records:

        return None

    return records[0]


# ============================================================
# 16. Classify file processing eligibility
# ============================================================

def classify_source_file(
    connection,
    config_id,
    file_metadata
):

    history = get_file_processing_history(
        connection,
        config_id,
        file_metadata["file_id"]
    )

    if history is None:

        logger.info(
            "New source file: %s",
            file_metadata["file_name"]
        )

        return "NEW"

    if (
        history["FILE_CHECKSUM"]
        != file_metadata["file_checksum"]
    ):

        raise RuntimeError(
            "File checksum does not match "
            "existing processing history"
        )

    status = history["PROCESSING_STATUS"]

    if status == "SUCCESS":

        logger.info(
            "File already processed successfully: %s",
            file_metadata["file_name"]
        )

        return "SKIP"

    logger.warning(
        "Existing file requires recovery. "
        "File: %s | Status: %s | Stage: %s",
        file_metadata["file_name"],
        status,
        history["PROCESSING_STAGE"]
    )

    return "RECOVERY_REQUIRED"


# ============================================================
# 17. Prepare discovered source files
# ============================================================

def prepare_source_files(
    connection,
    s3_client,
    config_id,
    discovered_files
):

    eligible_files = []

    skipped_count = 0

    recovery_count = 0

    for file_metadata in discovered_files:

        logger.info(
            "Preparing source file: %s",
            file_metadata["file_name"]
        )

        file_metadata["file_checksum"] = (
            calculate_file_checksum(
                s3_client,
                file_metadata
            )
        )

        file_metadata["file_id"] = generate_file_id(
            config_id,
            file_metadata
        )

        classification = classify_source_file(
            connection,
            config_id,
            file_metadata
        )

        file_metadata["classification"] = (
            classification
        )

        if classification == "NEW":

            eligible_files.append(file_metadata)

        elif classification == "SKIP":

            skipped_count += 1

        elif classification == "RECOVERY_REQUIRED":

            recovery_count += 1

    logger.info("=" * 60)
    logger.info("FILE PROCESSING SUMMARY")
    logger.info("=" * 60)

    logger.info(
        "Files discovered: %s",
        len(discovered_files)
    )

    logger.info(
        "New eligible files: %s",
        len(eligible_files)
    )

    logger.info(
        "Duplicate files skipped: %s",
        skipped_count
    )

    logger.info(
        "Files requiring recovery: %s",
        recovery_count
    )

    logger.info("=" * 60)

    return eligible_files, skipped_count, recovery_count



# ============================================================
# 18. Generate batch identifier
# ============================================================

def generate_batch_id():

    batch_id = str(uuid.uuid4())

    logger.info(
        "Generated batch ID: %s",
        batch_id
    )

    return batch_id


# ============================================================
# 19. Register pipeline batch
# ============================================================

def register_pipeline_batch(
    cursor,
    batch_id,
    config_id,
    environment,
    load_type,
    discovered_count,
    skipped_count,
    data_layer
):

    query = """
        INSERT INTO
            HEALTHCARE_DEV.CONTROL.PIPELINE_BATCH_LOG
        (
            BATCH_ID,
            CONFIG_ID,
            ENVIRONMENT,
            DATA_LAYER,
            LOAD_TYPE,
            GLUE_JOB_NAME,
            PIPELINE_STATUS,
            PROCESSING_STAGE,
            FILES_DISCOVERED,
            FILES_PROCESSED,
            FILES_SKIPPED,
            FILES_FAILED,
            SOURCE_RECORD_COUNT,
            TARGET_RECORD_COUNT,
            REJECTED_RECORD_COUNT,
            NULL_KEY_COUNT,
            DUPLICATE_KEY_COUNT
        )
        VALUES
        (
            %s, %s, %s, %s, %s, %s,
            'STARTED',
            'REGISTRATION',
            %s, 0, %s, 0,
            NULL,
            NULL,
            NULL,
            NULL,
            NULL
        )
    """

    cursor.execute(
        query,
        (
            batch_id,
            config_id,
            environment,
            data_layer,
            load_type,
            GLUE_JOB_NAME,
            discovered_count,
            skipped_count
        )
    )

    if cursor.rowcount != 1:

        raise RuntimeError(
            "Pipeline batch registration failed"
        )

    logger.info(
        "Batch record prepared: %s | Data layer: %s",
        batch_id,
        data_layer
    )

# ============================================================
# 20. Register individual source file
# ============================================================

def register_source_file(
    cursor,
    batch_id,
    config_id,
    load_type,
    file_metadata
):

    query = """
        INSERT INTO
            HEALTHCARE_DEV.CONTROL.FILE_PROCESSING_CONTROL
        (
            FILE_ID,
            CONFIG_ID,
            BATCH_ID,
            SOURCE_FILE,
            FILE_NAME,
            FILE_CHECKSUM,
            FILE_SIZE_BYTES,
            S3_VERSION_ID,
            FILE_LAST_MODIFIED,
            LOAD_TYPE,
            PROCESSING_STATUS,
            PROCESSING_STAGE,
            RETRY_COUNT,
            GLUE_JOB_RUN_ID,
            SOURCE_RECORD_COUNT,
            TARGET_RECORD_COUNT,
            REJECTED_RECORD_COUNT,
            NULL_KEY_COUNT,
            DUPLICATE_KEY_COUNT
        )
        SELECT
            %s,
            %s,
            %s,
            %s,
            %s,
            %s,
            %s,
            %s,
            TO_TIMESTAMP_LTZ(
                %s,
                'YYYY-MM-DD"T"HH24:MI:SS.FF6TZH:TZM'
            ),
            %s,
            'DISCOVERED',
            'REGISTRATION',
            0,
            NULL,
            NULL,
            NULL,
            NULL,
            NULL,
            NULL
    """

    cursor.execute(
        query,
        (
            file_metadata["file_id"],
            config_id,
            batch_id,
            file_metadata["source_file"],
            file_metadata["file_name"],
            file_metadata["file_checksum"],
            file_metadata["file_size_bytes"],
            file_metadata["version_id"],
            file_metadata["last_modified"].isoformat(
                timespec="microseconds"
            ),
            load_type
        )
    )

    if cursor.rowcount != 1:

        raise RuntimeError(
            "Source file registration failed"
        )

    logger.info(
        "File record prepared: %s",
        file_metadata["file_name"]
    )

# ============================================================
# 21. Register batch and files transactionally
# ============================================================

def register_ingestion_batch(
    connection,
    config_id,
    environment,
    load_type,
    discovered_files,
    eligible_files,
    skipped_count,
    data_layer
):

    # Validate eligible files

    if not eligible_files:

        raise ValueError(
            "Cannot register a batch without eligible files"
        )

    # Validate data layer

    data_layer = str(data_layer).strip().upper()

    if data_layer != "BRONZE":

        raise ValueError(
            f"Unsupported ingestion data layer: {data_layer}"
        )

    # Validate file count reconciliation

    if (
        len(discovered_files)
        != len(eligible_files) + skipped_count
    ):

        raise RuntimeError(
            "File discovery reconciliation failed"
        )

    # Generate batch ID

    batch_id = generate_batch_id()

    with connection.cursor() as cursor:

        cursor.execute("BEGIN TRANSACTION")

        try:

            # Check for existing active batches

            cursor.execute(
                """
                SELECT BATCH_ID
                FROM HEALTHCARE_DEV.CONTROL.PIPELINE_BATCH_LOG
                WHERE CONFIG_ID = %s
                  AND ENVIRONMENT = %s
                  AND PIPELINE_STATUS = 'STARTED'
                """,
                (
                    config_id,
                    environment
                )
            )

            active_batches = cursor.fetchall()

            if active_batches:

                raise RuntimeError(
                    "An active batch already exists for "
                    f"CONFIG_ID={config_id}. "
                    "Resume or recover the existing batch "
                    "before registering a new one."
                )

            # Recheck file history before registration

            for file_metadata in eligible_files:

                history = get_file_processing_history(
                    connection,
                    config_id,
                    file_metadata["file_id"]
                )

                if history is not None:

                    raise RuntimeError(
                        "File processing history changed "
                        "before registration"
                    )

            # Register parent batch record

            register_pipeline_batch(
                cursor=cursor,
                batch_id=batch_id,
                config_id=config_id,
                environment=environment,
                load_type=load_type,
                discovered_count=len(discovered_files),
                skipped_count=skipped_count,
                data_layer=data_layer
            )

            # Register all eligible source files

            for file_metadata in eligible_files:

                register_source_file(
                    cursor=cursor,
                    batch_id=batch_id,
                    config_id=config_id,
                    load_type=load_type,
                    file_metadata=file_metadata
                )

            # Commit parent and child records

            cursor.execute("COMMIT")

        except Exception:

            cursor.execute("ROLLBACK")

            logger.exception(
                "Batch registration failed. "
                "Transaction rollback requested."
            )

            raise

    logger.info(
        "Batch registration committed successfully"
    )

    logger.info(
        "Batch ID: %s",
        batch_id
    )

    logger.info(
        "Data layer: %s",
        data_layer
    )

    logger.info(
        "Registered files: %s",
        len(eligible_files)
    )

    return batch_id

# ============================================================
# 22. Retrieve existing batch for resume
# ============================================================

def get_resume_batch(
    connection,
    config_id,
    environment,
    load_type,
    batch_id
):

    query = """
        SELECT
            BATCH_ID,
            CONFIG_ID,
            ENVIRONMENT,
            DATA_LAYER,
            LOAD_TYPE,
            GLUE_JOB_NAME,
            PIPELINE_STATUS,
            PROCESSING_STAGE,
            FILES_DISCOVERED,
            FILES_PROCESSED,
            FILES_SKIPPED,
            FILES_FAILED
        FROM HEALTHCARE_DEV.CONTROL.PIPELINE_BATCH_LOG
        WHERE CONFIG_ID = %s
          AND ENVIRONMENT = %s
          AND PIPELINE_STATUS = 'STARTED'
    """

    with connection.cursor(DictCursor) as cursor:

        cursor.execute(
            query,
            (
                config_id,
                environment
            )
        )

        records = cursor.fetchall()

    # Validate active batch count

    if len(records) != 1:

        raise RuntimeError(
            "Expected exactly one active batch "
            "for the ingestion configuration"
        )

    batch = records[0]

    # Validate batch identity

    if batch["BATCH_ID"] != batch_id:

        raise RuntimeError(
            "Requested batch ID does not match "
            "the active batch"
        )

    # Validate load type

    if batch["LOAD_TYPE"] != load_type:

        raise RuntimeError(
            "Requested load type does not match "
            "the registered batch"
        )

    # Validate data layer

    if batch["DATA_LAYER"] != "BRONZE":

        raise RuntimeError(
            "Unsupported batch data layer"
        )

    # Validate Glue job name

    if batch["GLUE_JOB_NAME"] != GLUE_JOB_NAME:

        raise RuntimeError(
            "Unexpected Glue job name in batch registration"
        )

    # Validate discovery counters

    discovered_count = batch["FILES_DISCOVERED"]
    skipped_count = batch["FILES_SKIPPED"]

    if (
        discovered_count is None
        or skipped_count is None
        or discovered_count < 0
        or skipped_count < 0
        or skipped_count > discovered_count
    ):

        raise RuntimeError(
            "Invalid batch file discovery counts"
        )

    batch["FILES_ELIGIBLE"] = (
        discovered_count - skipped_count
    )

    logger.info("=" * 60)

    logger.info("EXISTING BATCH RESUME")

    logger.info("=" * 60)

    logger.info(
        "Batch ID: %s",
        batch["BATCH_ID"]
    )

    logger.info(
        "Data layer: %s",
        batch["DATA_LAYER"]
    )

    logger.info(
        "Batch status: %s",
        batch["PIPELINE_STATUS"]
    )

    logger.info(
        "Processing stage: %s",
        batch["PROCESSING_STAGE"]
    )

    logger.info(
        "Files discovered: %s",
        discovered_count
    )

    logger.info(
        "Files skipped: %s",
        skipped_count
    )

    logger.info(
        "Eligible files: %s",
        batch["FILES_ELIGIBLE"]
    )

    return batch

# ============================================================
# 23. Retrieve registered batch files
# ============================================================

def get_registered_batch_files(
    connection,
    batch
):

    query = """
        SELECT
            FILE_ID,
            CONFIG_ID,
            BATCH_ID,
            SOURCE_FILE,
            FILE_NAME,
            FILE_CHECKSUM,
            FILE_SIZE_BYTES,
            S3_VERSION_ID,
            FILE_LAST_MODIFIED,
            LOAD_TYPE,
            GLUE_JOB_RUN_ID,
            PROCESSING_STATUS,
            PROCESSING_STAGE,
            RETRY_COUNT
        FROM HEALTHCARE_DEV.CONTROL.FILE_PROCESSING_CONTROL
        WHERE BATCH_ID = %s
        ORDER BY
            SOURCE_FILE,
            FILE_ID
    """

    with connection.cursor(DictCursor) as cursor:

        cursor.execute(
            query,
            (batch["BATCH_ID"],)
        )

        registered_files = cursor.fetchall()

    # Validate registered file count

    if (
        len(registered_files)
        != batch["FILES_ELIGIBLE"]
    ):

        raise RuntimeError(
            "Registered file count does not match "
            "the eligible file count"
        )

    # Validate unique file identifiers

    file_ids = [
        file_record["FILE_ID"]
        for file_record in registered_files
    ]

    if len(file_ids) != len(set(file_ids)):

        raise RuntimeError(
            "Duplicate file IDs detected in batch"
        )

    pending_files = []

    successful_count = 0

    failed_count = 0

    for file_record in registered_files:

        # Validate registration identity

        if (
            file_record["CONFIG_ID"] != batch["CONFIG_ID"]
            or file_record["LOAD_TYPE"] != batch["LOAD_TYPE"]
        ):

            raise RuntimeError(
                "Invalid file registration identity"
            )

        status = file_record["PROCESSING_STATUS"]

        processing_stage = (
            file_record["PROCESSING_STAGE"]
        )

        if status == "SUCCESS":

            if processing_stage != "COMPLETED":

                raise RuntimeError(
                    "Successful file has an invalid stage"
                )

            successful_count += 1

            logger.info(
                "Previously completed file: %s",
                file_record["FILE_NAME"]
            )

        elif status == "FAILED":

            failed_count += 1

            logger.warning(
                "Failed file requires recovery: %s",
                file_record["FILE_NAME"]
            )

        elif status == "DISCOVERED":

            if (
                processing_stage != "REGISTRATION"
                or file_record["GLUE_JOB_RUN_ID"] is not None
            ):

                raise RuntimeError(
                    "Discovered file has inconsistent "
                    "execution information"
                )

            pending_files.append(
                file_record
            )

        elif status == "PROCESSING":

            raise RuntimeError(
                "File has an unfinished execution. "
                "Reconcile the existing Glue job run "
                "before resuming the batch."
            )

        else:

            raise RuntimeError(
                f"Unsupported file processing status: {status}"
            )

    logger.info("=" * 60)

    logger.info("REGISTERED FILE SUMMARY")

    logger.info("=" * 60)

    logger.info(
        "Registered files: %s",
        len(registered_files)
    )

    logger.info(
        "Successful files: %s",
        successful_count
    )

    logger.info(
        "Failed files: %s",
        failed_count
    )

    logger.info(
        "Pending files: %s",
        len(pending_files)
    )

    return pending_files

# ============================================================
# 24. Validate registered S3 source file
# ============================================================

def validate_registered_source_file(
    s3_client,
    file_record,
    source_path
):

    registered_source = file_record["SOURCE_FILE"]

    logger.info(
        "Validating registered source file: %s",
        file_record["FILE_NAME"]
    )

    # Resolve registered file location

    bucket, key = parse_s3_path(
        registered_source
    )

    # Resolve configured source location

    configured_bucket, configured_key = parse_s3_path(
        source_path
    )

    # Validate configured bucket

    if bucket != configured_bucket:

        raise RuntimeError(
            "Registered file does not belong "
            "to the configured S3 bucket"
        )

    # Validate configured source location

    if file_record["LOAD_TYPE"] == "FULL":

        if key != configured_key:

            raise RuntimeError(
                "Registered FULL load source does not "
                "match the ingestion configuration"
            )

    elif file_record["LOAD_TYPE"] == "INCREMENTAL":

        if (
            not configured_key.endswith("/")
            or not key.startswith(configured_key)
        ):

            raise RuntimeError(
                "Registered incremental file is outside "
                "the configured S3 source prefix"
            )

    else:

        raise RuntimeError(
            "Unsupported registered load type"
        )

    # Validate supported source file format

    if (
        not key.endswith(".csv.gz")
        or key.rsplit("/", 1)[-1]
        != file_record["FILE_NAME"]
    ):

        raise RuntimeError(
            "Invalid registered source file name"
        )

    # Retrieve current S3 object metadata

    file_metadata = get_s3_file_metadata(
        s3_client,
        bucket,
        key
    )

    # Validate registered source version

    if (
        file_metadata["version_id"]
        != file_record["S3_VERSION_ID"]
    ):

        raise RuntimeError(
            "Source file version changed "
            "after batch registration"
        )

    # Validate file size

    if (
        file_metadata["file_size_bytes"]
        != file_record["FILE_SIZE_BYTES"]
    ):

        raise RuntimeError(
            "Source file size changed "
            "after batch registration"
        )

    # Recalculate checksum

    current_checksum = calculate_file_checksum(
        s3_client,
        file_metadata
    )

    if (
        current_checksum
        != file_record["FILE_CHECKSUM"]
    ):

        raise RuntimeError(
            "Source file checksum changed "
            "after batch registration"
        )

    # Recalculate deterministic file ID

    current_file_id = generate_file_id(
        file_record["CONFIG_ID"],
        file_metadata
    )

    if (
        current_file_id
        != file_record["FILE_ID"]
    ):

        raise RuntimeError(
            "Registered file identity validation failed"
        )

    # Check current version again after reading

    latest_metadata = get_s3_file_metadata(
        s3_client,
        bucket,
        key
    )

    if (
        latest_metadata["version_id"]
        != file_record["S3_VERSION_ID"]
    ):

        raise RuntimeError(
            "Source file changed during validation"
        )

    # Preserve validated execution metadata

    file_metadata["file_checksum"] = (
        current_checksum
    )

    file_metadata["file_id"] = (
        current_file_id
    )

    file_metadata["batch_id"] = (
        file_record["BATCH_ID"]
    )

    file_metadata["config_id"] = (
        file_record["CONFIG_ID"]
    )

    file_metadata["load_type"] = (
        file_record["LOAD_TYPE"]
    )

    logger.info(
        "Registered source version validated: %s",
        file_record["S3_VERSION_ID"]
    )

    logger.info(
        "Registered file checksum validated successfully"
    )

    logger.info(
        "Registered file identity validated successfully"
    )

    return file_metadata

# ============================================================
# 25. Execute Snowflake stored procedure
# ============================================================

def execute_snowflake_procedure(
    connection,
    procedure_name,
    query,
    parameters,
    expected_statuses
):

    logger.info(
        "Executing Snowflake procedure: %s",
        procedure_name
    )

    with connection.cursor() as cursor:

        cursor.execute(
            query,
            parameters
        )

        result = cursor.fetchone()

        if cursor.fetchone() is not None:

            raise RuntimeError(
                f"{procedure_name} returned multiple rows"
            )

    # Validate procedure result

    if (
        not result
        or result[0] is None
    ):

        raise RuntimeError(
            f"{procedure_name} returned no result"
        )

    response = str(result[0])

    execution_status = (
        response.split("|", 1)[0].strip()
    )

    # Validate expected procedure response

    if execution_status not in expected_statuses:

        raise RuntimeError(
            f"Unexpected response status "
            f"from {procedure_name}"
        )

    logger.info(
        "Procedure execution completed: %s | Status: %s",
        procedure_name,
        execution_status
    )

    return response

# ============================================================
# 26. Prepare individual file for ingestion
# ============================================================

def prepare_ingestion_file(
    connection,
    config_id,
    batch_id,
    file_id
):

    logger.info(
        "Preparing file for ingestion: %s",
        file_id
    )

    query = """
        CALL HEALTHCARE_DEV.CONTROL.SP_PREPARE_INGESTION(
            %s,
            %s,
            %s
        )
    """

    response = execute_snowflake_procedure(
        connection=connection,
        procedure_name="SP_PREPARE_INGESTION",
        query=query,
        parameters=(
            config_id,
            batch_id,
            file_id
        ),
        expected_statuses=("READY",)
    )

    logger.info(
        "File preparation completed successfully"
    )

    return response

# ============================================================
# 27. Finalize individual file ingestion
# ============================================================

def finalize_ingestion_file(
    connection,
    config_id,
    batch_id,
    file_id,
    glue_job_run_id
):

    logger.info(
        "Finalizing file ingestion: %s",
        file_id
    )

    if not glue_job_run_id:

        raise ValueError(
            "Glue job run ID is required "
            "for file finalization"
        )

    query = """
        CALL HEALTHCARE_DEV.CONTROL.SP_FINALIZE_INGESTION(
            %s,
            %s,
            %s,
            %s
        )
    """

    response = execute_snowflake_procedure(
        connection=connection,
        procedure_name="SP_FINALIZE_INGESTION",
        query=query,
        parameters=(
            config_id,
            batch_id,
            file_id,
            glue_job_run_id
        ),
        expected_statuses=("SUCCESS",)
    )

    logger.info(
        "File ingestion finalized successfully"
    )

    return response

# ============================================================
# 28. Finalize overall ingestion batch
# ============================================================

def finalize_ingestion_batch(
    connection,
    config_id,
    batch_id
):

    logger.info(
        "Finalizing ingestion batch: %s",
        batch_id
    )

    query = """
        CALL HEALTHCARE_DEV.CONTROL.SP_FINALIZE_BATCH(
            %s,
            %s
        )
    """

    response = execute_snowflake_procedure(
        connection=connection,
        procedure_name="SP_FINALIZE_BATCH",
        query=query,
        parameters=(
            config_id,
            batch_id
        ),
        expected_statuses=(
            "SUCCESS",
            "PARTIAL_SUCCESS",
            "FAILED"
        )
    )

    batch_status = (
        response.split("|", 1)[0].strip()
    )

    logger.info(
        "Final batch status: %s",
        batch_status
    )

    return batch_status

# ============================================================
# 29. Mark individual file as failed
# ============================================================

def mark_ingestion_file_failed(
    connection,
    config_id,
    batch_id,
    file_id,
    glue_job_run_id,
    failed_stage,
    error_message
):

    allowed_stages = (
        "PREPARATION",
        "GLUE_SUBMISSION",
        "GLUE_EXECUTION",
        "FINALIZATION",
        "RECOVERY"
    )

    failed_stage = (
        str(failed_stage).strip().upper()
    )

    if failed_stage not in allowed_stages:

        raise ValueError(
            "Invalid file failure stage"
        )

    if (
        error_message is None
        or not str(error_message).strip()
    ):

        raise ValueError(
            "Error message is required"
        )

    # The caller must supply a sanitized error summary.
    # Do not pass credentials or patient data.

    safe_error_message = (
        str(error_message).strip()[:4000]
    )

    logger.warning(
        "Marking file as failed: %s | Stage: %s",
        file_id,
        failed_stage
    )

    query = """
        CALL HEALTHCARE_DEV.CONTROL.SP_MARK_FILE_FAILED(
            %s,
            %s,
            %s,
            %s,
            %s,
            %s
        )
    """

    response = execute_snowflake_procedure(
        connection=connection,
        procedure_name="SP_MARK_FILE_FAILED",
        query=query,
        parameters=(
            config_id,
            batch_id,
            file_id,
            glue_job_run_id,
            failed_stage,
            safe_error_message
        ),
        expected_statuses=("FILE_FAILED",)
    )

    logger.warning(
        "File failure recorded successfully"
    )

    return response

# ============================================================
# 30. Recover failed ingestion file
# ============================================================

def recover_failed_ingestion_file(
    connection,
    config_id,
    batch_id,
    file_id,
    glue_job_run_id,
    expected_stage_count,
    approve_cleanup=False,
    requeue=True
):

    if (
        type(expected_stage_count) is not int
        or expected_stage_count < 0
    ):

        raise ValueError(
            "Expected staging count must be "
            "a non-negative integer"
        )

    if (
        type(approve_cleanup) is not bool
        or type(requeue) is not bool
    ):

        raise ValueError(
            "Recovery options must be Boolean values"
        )

    if (
        expected_stage_count > 0
        and not approve_cleanup
    ):

        raise RuntimeError(
            "Staging cleanup has not been approved"
        )

    logger.info(
        "Starting controlled file recovery: %s",
        file_id
    )

    query = """
        CALL HEALTHCARE_DEV.CONTROL.SP_RECOVER_FAILED_FILE(
            %s,
            %s,
            %s,
            %s,
            %s,
            %s,
            %s
        )
    """

    response = execute_snowflake_procedure(
        connection=connection,
        procedure_name="SP_RECOVER_FAILED_FILE",
        query=query,
        parameters=(
            config_id,
            batch_id,
            file_id,
            glue_job_run_id,
            expected_stage_count,
            approve_cleanup,
            requeue
        ),
        expected_statuses=("RECOVERY_SUCCESS",)
    )

    logger.info(
        "Controlled file recovery completed"
    )

    return response

# ============================================================
# AWS GLUE JOB SUBMISSION
# ============================================================

def start_glue_job(
    glue_submit_client,
    config_id,
    batch_id,
    file_id,
    load_type,
    source_file,
    source_version_id
):
    if config_id <= 0 or not source_version_id or source_version_id == "null":
        raise ValueError("Invalid Glue source identity")

    job_arguments = {
        "--config_id": str(config_id),
        "--batch_id": batch_id,
        "--file_id": file_id,
        "--load_type": load_type,
        "--source_file": source_file,
        "--source_version_id": source_version_id,
        "--job-bookmark-option": "job-bookmark-disable"
    }

    logging.info("=" * 60)
    logging.info("AWS GLUE JOB SUBMISSION")
    logging.info("=" * 60)

    logging.info("Glue job: %s", GLUE_JOB_NAME)
    logging.info("Configuration ID: %s", config_id)
    logging.info("Batch ID: %s", batch_id)
    logging.info("File ID: %s", file_id)
    logging.info("Load type: %s", load_type)
    logging.info("Source file: %s", source_file)

    try:
        max_attempts = 4
        retry_interval = 30

        for attempt in range(1, max_attempts + 1):

            try:

                response = glue_submit_client.start_job_run(
                    JobName=GLUE_JOB_NAME,
                    JobRunQueuingEnabled=False,
                    Arguments=job_arguments
                )

                break

            except glue_submit_client.exceptions.ConcurrentRunsExceededException:

                if attempt == max_attempts:
                    raise

                logger.warning(
                    "Glue concurrency limit reached. "
                    "Attempt %s of %s. Retrying in %s seconds.",
                    attempt,
                    max_attempts,
                    retry_interval
                )

                time.sleep(retry_interval)

        job_run_id = response["JobRunId"]
        if not isinstance(job_run_id, str) or not job_run_id.strip():
            raise RuntimeError("AWS returned an invalid job run ID")

    except Exception as exc:
        logging.error(
            "Glue submission could not be confirmed. "
            "Do not resubmit until the job history is verified."
        )

        raise RuntimeError(
            "Glue submission requires reconciliation"
        ) from exc

    logging.info("Glue job submitted successfully")
    logging.info("Glue job run ID: %s", job_run_id)

    return job_run_id

# ============================================================
# 31. Execution preflight (read-only)
# ============================================================

ACTIVE_GLUE_STATES = {"STARTING", "RUNNING", "STOPPING", "WAITING"}
FAILED_GLUE_STATES = {"FAILED", "STOPPED", "TIMEOUT", "ERROR", "EXPIRED"}
TERMINAL_GLUE_STATES = FAILED_GLUE_STATES | {"SUCCEEDED"}

def validate_glue_execution_configuration(glue_client, s3_client, config):

    resolve_staging_table(config)
    if (
        config["TARGET_SCHEMA"] != "BRONZE"
        or config["WRITE_MODE"] != "APPEND"
        or not re.fullmatch(r"[A-Z_][A-Z0-9_]*", config["TARGET_TABLE"])
    ):
        raise RuntimeError("Unsupported target configuration")

    job = glue_client.get_job(JobName=GLUE_JOB_NAME)["Job"]
    command = job["Command"]

    if (
        job["Name"] != GLUE_JOB_NAME
        or command["Name"] != "glueetl"
        or job.get("GlueVersion") != "5.0"
        or job.get("MaxRetries") != 0
        or job.get("ExecutionProperty", {}).get("MaxConcurrentRuns") != 1
        or job.get("JobRunQueuingEnabled", False)
    ):
        raise RuntimeError("Unexpected Glue job execution configuration")

    expected_script = (
        "s3://healthcare-de-dev-kalyan-2026/scripts/glue/"
        "healthcare-dev-metadata-driven-ingestion.py"
    )

    if command["ScriptLocation"] != expected_script:
        raise RuntimeError("Unexpected deployed Glue script location")

    runtime_keys = {
        "--config_id", "--batch_id", "--file_id",
        "--load_type", "--source_file", "--source_version_id", "--job-bookmark-option"
    }
    overridden = runtime_keys.intersection(
        job.get("NonOverridableArguments") or {}
    )
    if overridden:
        raise RuntimeError(
            "Remove non-overridable ingestion arguments: "
            + ", ".join(sorted(overridden))
        )

    # Fail closed if the known scripted ETL has been replaced or if
    # a subsequent Visual Studio save has regenerated the old job.
    parsed_script = urlparse(expected_script)
    bucket = parsed_script.netloc
    key = parsed_script.path.lstrip("/")
    response = s3_client.get_object(
        Bucket=bucket, Key=key, ExpectedBucketOwner=EXPECTED_AWS_ACCOUNT
    )
    body = response["Body"]
    try:
        script = body.read().decode("utf-8-sig")
    finally:
        body.close()

    tree = ast.parse(script)
    forbidden = (
        "sp_prepare_ingestion", "sp_finalize_ingestion",
        "preactions", "postactions"
    )
    for node in ast.walk(tree):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            if any(token in node.value.lower() for token in forbidden):
                raise RuntimeError(
                    "Deployed Glue script contains legacy SQL hooks. "
                    "Remove them from the staging target and save the job."
                )

    # Normalize Windows line endings for the approved script fingerprint.
    approved_hash = "585dc27589dadf26cf7b8c30248f5cb6041fe971231a99d78c25f25fc7a1b757"
    actual_hash = hashlib.sha256(
        script.replace("\r\n", "\n").encode("utf-8")
    ).hexdigest()
    if actual_hash != approved_hash:
        raise RuntimeError(
            "Deployed Glue script does not match the reviewed dynamic ETL. "
            "Upload the matching script before execution."
        )

    logger.info("Glue execution preflight completed")
    return max(900, int(job.get("Timeout", 10)) * 60 + 300)


def assert_no_active_glue_runs(glue_client):

    # This is a safety check, not a distributed lock.
    paginator = glue_client.get_paginator("get_job_runs")
    for page in paginator.paginate(JobName=GLUE_JOB_NAME):
        for run in page.get("JobRuns", []):
            state = run.get("JobRunState")
            if state not in TERMINAL_GLUE_STATES:
                raise RuntimeError(
                    "An active or unknown Glue run exists: "
                    f"{run.get('Id')} | {state}"
                )


def resolve_staging_table(config):

    if config["TARGET_DATABASE"] != "HEALTHCARE_DEV" or config["STAGING_SCHEMA"] != "STAGING":
        raise RuntimeError("Unexpected staging location")
    table = config["STAGING_TABLE"]
    if not isinstance(table, str) or not re.fullmatch(r"[A-Z_][A-Z0-9_]*", table):
        raise RuntimeError("Invalid staging table identifier")
    return f'HEALTHCARE_DEV.STAGING.{table}'


def assert_staging_empty(connection, config):

    table = resolve_staging_table(config)
    with connection.cursor() as cursor:
        cursor.execute(f"SELECT COUNT(*) FROM {table}")
        count = int(cursor.fetchone()[0])
    if count != 0:
        raise RuntimeError(
            f"{table} contains {count} rows. Controlled recovery required."
        )


# ============================================================
# 32. Persist Glue job run ID
# ============================================================

def update_file_glue_job_run_id(
    connection, config_id, batch_id, file_id, glue_job_run_id
):

    query = """
        UPDATE HEALTHCARE_DEV.CONTROL.FILE_PROCESSING_CONTROL
        SET GLUE_JOB_RUN_ID = %s,
            UPDATED_TIMESTAMP = CURRENT_TIMESTAMP()
        WHERE CONFIG_ID = %s
          AND BATCH_ID = %s
          AND FILE_ID = %s
          AND PROCESSING_STATUS = 'PROCESSING'
          AND PROCESSING_STAGE = 'STAGING_LOAD'
          AND GLUE_JOB_RUN_ID IS NULL
          AND EXISTS (
              SELECT 1
              FROM HEALTHCARE_DEV.CONTROL.PIPELINE_BATCH_LOG B
              WHERE B.CONFIG_ID = %s
                AND B.BATCH_ID = %s
                AND B.DATA_LAYER = 'BRONZE'
                AND B.PIPELINE_STATUS = 'STARTED'
          )
    """
    try:
        with connection.cursor() as cursor:
            cursor.execute("BEGIN TRANSACTION")
            try:
                cursor.execute(query, (
                    glue_job_run_id, config_id, batch_id, file_id,
                    config_id, batch_id
                ))
                if cursor.rowcount != 1:
                    raise RuntimeError("Unexpected file audit update count")
            except Exception:
                cursor.execute("ROLLBACK")
                raise

            # A commit exception can mean the outcome is unknown.
            cursor.execute("COMMIT")

    except Exception:
        logger.error(
            "Run ID persistence not confirmed. Do not resubmit: %s",
            glue_job_run_id
        )
        raise

    logger.info("Persisted Glue job run ID: %s", glue_job_run_id)


# ============================================================
# 33. Monitor AWS Glue job
# ============================================================

def monitor_glue_job(
    glue_client, job_run_id, polling_interval=15, max_wait_seconds=900
):

    deadline = time.monotonic() + max_wait_seconds
    previous_state = None

    while time.monotonic() < deadline:
        response = glue_client.get_job_run(
            JobName=GLUE_JOB_NAME, RunId=job_run_id,
            PredecessorsIncluded=False
        )
        run = response["JobRun"]

        if run.get("Id") != job_run_id:
            raise RuntimeError("Unexpected Glue job run identity")

        state = run["JobRunState"]
        if state != previous_state:
            logger.info("Glue run %s | State: %s", job_run_id, state)
            previous_state = state

        if state in TERMINAL_GLUE_STATES:
            return state

        if state not in ACTIVE_GLUE_STATES:
            raise RuntimeError(f"Unknown Glue job state: {state}")

        time.sleep(min(polling_interval, max(0, deadline - time.monotonic())))

    raise TimeoutError(
        f"Monitoring timeout for {job_run_id}; reconcile AWS status "
        "before any retry or recovery"
    )


# ============================================================
# 34. Execute registered files sequentially
# ============================================================

def verify_source_version(s3_client, file_metadata):

    current = get_s3_file_metadata(
        s3_client, file_metadata["bucket"], file_metadata["key"]
    )
    if (
        current["version_id"] != file_metadata["version_id"]
        or current["file_size_bytes"] != file_metadata["file_size_bytes"]
    ):
        raise RuntimeError(
            "Registered source changed. Stop and reconcile the batch."
        )


def execute_registered_batch(
    connection, s3_client, glue_client, glue_submit_client,
    config, batch_id, validated_files
):

    config_id = config["CONFIG_ID"]
    for index, metadata in enumerate(validated_files, start=1):
        file_id = metadata["file_id"]
        logger.info(
            "Processing file %s of %s: %s", index,
            len(validated_files), metadata["file_name"]
        )

        # Recheck before each file. Only one orchestrator may run in DEV.
        max_wait = validate_glue_execution_configuration(
            glue_client, s3_client, config
        )
        assert_no_active_glue_runs(glue_client)
        assert_staging_empty(connection, config)
        verify_source_version(s3_client, metadata)
        if get_ingestion_config(connection, config_id) != config:
            raise RuntimeError("Ingestion configuration changed; stop and reconcile")

        # Exceptions during preparation, submission, tracking or
        # finalization are intentionally NOT treated as definite failures.
        # Preserve audit state for reconciliation.
        prepare_ingestion_file(connection, config_id, batch_id, file_id)
        job_run_id = start_glue_job(
            glue_submit_client, config_id, batch_id, file_id,
            metadata["load_type"], metadata["source_file"], metadata["version_id"]
        )
        update_file_glue_job_run_id(
            connection, config_id, batch_id, file_id, job_run_id
        )
        state = monitor_glue_job(
            glue_client, job_run_id, max_wait_seconds=max_wait
        )

        if state == "SUCCEEDED":
            # Glue reads the current S3 path, not a pinned object version.
            # Source immutability is required during the run.
            verify_source_version(s3_client, metadata)
            if get_ingestion_config(connection, config_id) != config:
                raise RuntimeError("Ingestion configuration changed; stop and reconcile")
            finalize_ingestion_file(
                connection, config_id, batch_id, file_id, job_run_id
            )
        else:
            response = mark_ingestion_file_failed(
                connection, config_id, batch_id, file_id, job_run_id,
                "GLUE_EXECUTION", f"AWS Glue terminal state: {state}"
            )
            logger.warning("File failed: %s", file_id)

            # Never delete staging automatically or continue if recovery
            # is required. Leave the batch open for controlled recovery.
            if "RECOVERY_REQUIRED: TRUE" in response.upper():
                raise RuntimeError("Controlled file recovery required")

        assert_staging_empty(connection, config)

    # All registered children must be terminal; the procedure verifies this.
    assert_no_active_glue_runs(glue_client)
    assert_staging_empty(connection, config)
    status = finalize_ingestion_batch(connection, config_id, batch_id)
    if status != "SUCCESS":
        raise RuntimeError(f"Batch completed with status {status}")
    return status


def load_validated_batch_files(
    connection, s3_client, args, source_path, batch_id
):

    batch = get_resume_batch(
        connection=connection, config_id=args.config_id,
        environment=args.environment, load_type=args.load_type,
        batch_id=batch_id
    )
    pending = get_registered_batch_files(connection, batch)
    return [
        validate_registered_source_file(s3_client, record, source_path)
        for record in pending
    ]


# ============================================================
# 35. Main execution
# ============================================================

def main():

    args = parse_arguments()
    dbt_client = None

    if args.run_dbt:

        if not args.execute:
            raise ValueError(
                "--run-dbt requires --execute"
            )

        from orchestration.dbt_cloud.dbt_cloud_client import (
            DbtCloudClient
        )

        dbt_client = DbtCloudClient()
    logger.info("Starting metadata-driven ingestion framework")
    logger.info(
        "Environment: %s | Configuration ID: %s | Load type: %s",
        args.environment, args.config_id, args.load_type
    )

    aws_session = initialize_aws_session()
    s3_client = aws_session.client("s3")
    glue_client = aws_session.client("glue")

    # StartJobRun has no client idempotency token. Do not automatically
    # retry an ambiguous submission request.
    glue_submit_client = aws_session.client(
        "glue",
        config=Config(retries={"mode": "standard", "total_max_attempts": 1})
    )

    connection = get_snowflake_connection()
    try:
        validate_snowflake_session(connection)
        config = get_ingestion_config(connection, args.config_id)
        source_path = validate_ingestion_config(config, args.load_type)
        log_ingestion_config(config, source_path, args.load_type)

        if args.execute:
            validate_glue_execution_configuration(
                glue_client, s3_client, config
            )
            assert_no_active_glue_runs(glue_client)
            assert_staging_empty(connection, config)

        if args.resume_batch_id:
            batch_id = args.resume_batch_id
            validated_files = load_validated_batch_files(
                connection, s3_client, args, source_path, batch_id
            )
            logger.info("Files ready for resumed ingestion: %s",
                        len(validated_files))
            if not args.execute:
                logger.info(
                    "RESUME VALIDATION MODE: No control table writes performed"
                )
                return

        else:
            discovered_files = discover_source_files(
                s3_client, source_path, args.load_type
            )
            log_discovered_files(discovered_files)
            if not discovered_files:
                logger.info("No source files to process")
                return

            eligible_files, skipped_count, recovery_count = (
                prepare_source_files(
                    connection, s3_client, args.config_id, discovered_files
                )
            )

            if recovery_count:
                raise RuntimeError("Unfinished files require recovery")
            if not eligible_files:
                logger.info("No new files to process")
                return
            if not args.execute:
                logger.info("VALIDATION MODE: No database writes performed")
                return

            batch_id = register_ingestion_batch(
                connection=connection, config_id=args.config_id,
                environment=args.environment, load_type=args.load_type,
                discovered_files=discovered_files,
                eligible_files=eligible_files, skipped_count=skipped_count,
                data_layer=config["TARGET_SCHEMA"]
            )

            # Process from committed control records, not a second discovery.
            validated_files = load_validated_batch_files(
                connection, s3_client, args, source_path, batch_id
            )

        execute_registered_batch(
            connection, s3_client, glue_client, glue_submit_client,
            config, batch_id, validated_files
        )

        if args.run_dbt:

            from orchestration.dbt_cloud.batch_transformation import (
                run_dbt_for_batch
            )

            run_dbt_for_batch(
                connection=connection,
                batch_id=batch_id,
                client=dbt_client
            )

    finally:
        connection.close()
        logger.info("Snowflake connection closed")


if __name__ == "__main__":
    main()
