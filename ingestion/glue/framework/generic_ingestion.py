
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
        "--execute",
        action="store_true",
        help="Enable ingestion control table registration"
    )

    args = parser.parse_args()

    if args.config_id <= 0:
        parser.error("--config-id must be positive")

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
    skipped_count
):

    query = """
        INSERT INTO
            HEALTHCARE_DEV.CONTROL.PIPELINE_BATCH_LOG
        (
            BATCH_ID,
            CONFIG_ID,
            ENVIRONMENT,
            LOAD_TYPE,
            GLUE_JOB_NAME,
            PIPELINE_STATUS,
            PROCESSING_STAGE,
            FILES_DISCOVERED,
            FILES_PROCESSED,
            FILES_SKIPPED,
            FILES_FAILED
        )
        VALUES
        (
            %s, %s, %s, %s, %s,
            'STARTED',
            'REGISTRATION',
            %s, 0, %s, 0
        )
    """

    cursor.execute(
        query,
        (
            batch_id,
            config_id,
            environment,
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
        "Batch record prepared: %s",
        batch_id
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
            RETRY_COUNT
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
            0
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
    skipped_count
):

    if not eligible_files:

        raise ValueError(
            "Cannot register a batch without eligible files"
        )

    batch_id = generate_batch_id()

    with connection.cursor() as cursor:

        cursor.execute("BEGIN TRANSACTION")

        try:

            # Recheck file history before registration.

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

            # Register parent batch record.

            register_pipeline_batch(
                cursor,
                batch_id,
                config_id,
                environment,
                load_type,
                len(discovered_files),
                skipped_count
            )

            # Register all eligible source files.

            for file_metadata in eligible_files:

                register_source_file(
                    cursor,
                    batch_id,
                    config_id,
                    load_type,
                    file_metadata
                )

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
        "Registered files: %s",
        len(eligible_files)
    )

    return batch_id

# ============================================================
# 22. Main execution
# ============================================================

def main():

    args = parse_arguments()

    logger.info(
        "Starting metadata-driven ingestion framework"
    )

    logger.info(
        "Environment: %s", args.environment
    )

    logger.info(
        "Configuration ID: %s", args.config_id
    )

    logger.info(
        "Load type: %s", args.load_type
    )

    # 1. Initialize AWS session and clients

    aws_session = initialize_aws_session()

    s3_client = aws_session.client("s3")
    glue_client = aws_session.client("glue")

    logger.info("AWS S3 client initialized")
    logger.info("AWS Glue client initialized")

    # 2. Establish Snowflake connection

    connection = get_snowflake_connection()

    try:

        # 3. Validate Snowflake session

        validate_snowflake_session(connection)

        # 4. Retrieve ingestion configuration

        config = get_ingestion_config(
            connection,
            args.config_id
        )

        # 5. Validate ingestion configuration

        source_path = validate_ingestion_config(
            config,
            args.load_type
        )

        log_ingestion_config(
            config,
            source_path,
            args.load_type
        )

        logger.info(
            "Metadata configuration stage "
            "completed successfully"
        )

        # 6. Discover source files

        discovered_files = discover_source_files(
            s3_client,
            source_path,
            args.load_type
        )

        log_discovered_files(discovered_files)

        logger.info(
            "Source file discovery completed successfully"
        )

        # 7. Handle empty source

        if not discovered_files:

            logger.info(
                "No source files to process. "
                "Execution completed successfully."
            )

            return

        # 8. Generate checksum, file ID
        #    and detect duplicate files

        (
            eligible_files,
            skipped_count,
            recovery_count
        ) = prepare_source_files(
            connection,
            s3_client,
            args.config_id,
            discovered_files
        )

        # 9. Check for unfinished files

        if recovery_count:

            raise RuntimeError(
                "Unfinished files require recovery "
                "before ingestion can continue"
            )

        # 10. Check for eligible files

        if not eligible_files:

            logger.info(
                "No new files to process. "
                "Execution completed successfully."
            )

            return

        logger.info(
            "File identification and duplicate "
            "detection completed successfully"
        )

        # 11. Log final eligibility summary

        logger.info(
            "Files eligible for ingestion: %s",
            len(eligible_files)
        )

        logger.info(
            "Files skipped: %s",
            skipped_count
        )

        # 12. Validate execution mode

        if not args.execute:

            logger.info(
                "VALIDATION MODE: No database writes performed"
            )

            logger.info(
                "Use --execute to enable batch registration"
            )

            return

        # 13. Register batch and eligible files

        batch_id = register_ingestion_batch(
            connection=connection,
            config_id=args.config_id,
            environment=args.environment,
            load_type=args.load_type,
            discovered_files=discovered_files,
            eligible_files=eligible_files,
            skipped_count=skipped_count
        )

        logger.info(
            "Batch registration stage completed"
        )

        logger.info(
            "Batch awaiting Glue execution: %s",
            batch_id
        )


        logger.info(
            "Registration completed successfully. "
            "Ingestion has not started."
        )

    finally:

        # 12. Close Snowflake connection

        connection.close()

        logger.info(
            "Snowflake connection closed"
        )


if __name__ == "__main__":
    main()
