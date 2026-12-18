
"""
Healthcare Data Engineering Project

AWS Glue Patients Staging ETL

Responsibilities:
    - Validate runtime parameters
    - Read version-specific S3 source
    - Validate source schema
    - Standardize patient attributes
    - Perform data quality checks
    - Add ingestion metadata
    - Load Snowflake staging table

Orchestration and control table updates are handled
by generic_ingestion.py.
"""

import sys
import re
import uuid
import json

from datetime import datetime, timezone

from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame
from awsgluedq.transforms import EvaluateDataQuality

from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType
)
from pyspark import StorageLevel


# ============================================================
# 1. Job configuration
# ============================================================

SOURCE_BUCKET = "healthcare-de-dev-kalyan-2026"

SNOWFLAKE_CONNECTION = (
    "healthcare-dev-snowflake-connection"
)

SNOWFLAKE_DATABASE = "HEALTHCARE_DEV"
SNOWFLAKE_SCHEMA = "STAGING"
SNOWFLAKE_TABLE = "PATIENTS_STAGE"
SNOWFLAKE_ROLE = "GLUE_DEV_ROLE"

SOURCE_COLUMNS = [
    "subject_id",
    "gender",
    "anchor_age",
    "anchor_year",
    "anchor_year_group",
    "dod"
]

TARGET_COLUMNS = [
    "SUBJECT_ID",
    "GENDER",
    "ANCHOR_AGE",
    "ANCHOR_YEAR",
    "ANCHOR_YEAR_GROUP",
    "DOD",
    "FILE_ID",
    "BATCH_ID",
    "GLUE_JOB_RUN_ID",
    "SOURCE_FILE",
    "LOAD_TYPE",
    "INGESTION_TIMESTAMP"
]


# ============================================================
# 2. Retrieve runtime arguments
# ============================================================

def get_runtime_arguments():

    args = getResolvedOptions(
        sys.argv,
        [
            "JOB_NAME",
            "config_id",
            "batch_id",
            "file_id",
            "source_file",
            "source_read_path",
            "load_type",
            "expected_record_count"
        ]
    )

    return args


# ============================================================
# 3. Validate runtime arguments
# ============================================================

def validate_runtime_arguments(args):

    config_id = int(args["config_id"])

    if config_id != 1:
        raise ValueError(
            "This patients ETL supports CONFIG_ID=1 only"
        )

    batch_id = args["batch_id"]

    try:
        parsed_uuid = uuid.UUID(batch_id)

        if str(parsed_uuid) != batch_id:
            raise ValueError("Noncanonical batch ID")

    except ValueError as exc:

        raise ValueError(
            "Invalid batch UUID"
        ) from exc

    file_id = args["file_id"]

    if not re.fullmatch(
        r"[a-f0-9]{64}",
        file_id
    ):
        raise ValueError(
            "Invalid SHA-256 file identifier"
        )

    load_type = args["load_type"].upper()

    if load_type not in ("FULL", "INCREMENTAL"):
        raise ValueError("Invalid load type")

    source_file = args["source_file"]

    if not source_file.startswith(
        f"s3://{SOURCE_BUCKET}/landing/"
    ):
        raise ValueError(
            "Invalid original source path"
        )

    if not source_file.endswith(".csv.gz"):
        raise ValueError(
            "Unsupported source file format"
        )

    source_read_path = args["source_read_path"]

    expected_read_path = (
        f"s3://{SOURCE_BUCKET}/temp/ingestion/"
        f"{batch_id}/{file_id}/patients.csv.gz"
    )

    if source_read_path != expected_read_path:
        raise ValueError(
            "Unexpected version-specific source path"
        )

    expected_record_count = int(
        args["expected_record_count"]
    )

    if expected_record_count < -1:
        raise ValueError(
            "Invalid expected record count"
        )

    if (
        load_type == "FULL"
        and expected_record_count < 0
    ):
        raise ValueError(
            "FULL load requires an expected record count"
        )

    job_run_id = args.get("JOB_RUN_ID")

    if not job_run_id:
        raise ValueError(
            "Missing AWS Glue job run ID"
        )

    args["config_id"] = config_id
    args["load_type"] = load_type
    args["expected_record_count"] = (
        expected_record_count
    )

    return args


# ============================================================
# 4. Initialize Glue execution context
# ============================================================

def initialize_glue_context(args):

    sc = SparkContext.getOrCreate()

    glue_context = GlueContext(sc)

    spark = glue_context.spark_session

    spark.conf.set(
        "spark.sql.session.timeZone",
        "UTC"
    )

    spark.conf.set(
        "spark.sql.ansi.enabled",
        "true"
    )

    job = Job(glue_context)

    job.init(
        args["JOB_NAME"],
        args
    )

    return glue_context, spark, job


# ============================================================
# 5. Log runtime configuration
# ============================================================

def log_runtime_configuration(args, logger):

    logger.info(
        "Starting patients staging ETL"
    )

    for field in [
        "JOB_NAME",
        "JOB_RUN_ID",
        "config_id",
        "batch_id",
        "file_id",
        "source_file",
        "source_read_path",
        "load_type",
        "expected_record_count"
    ]:

        logger.info(
            f"{field}: {args[field]}"
        )


# ============================================================
# 6. Read source file
# ============================================================

def read_source_file(spark, source_read_path):

    source_schema = StructType(
        [
            StructField(
                column,
                StringType(),
                True
            )
            for column in SOURCE_COLUMNS
        ]
    )

    source_df = (
        spark.read
        .format("csv")
        .schema(source_schema)
        .option("header", "true")
        .option("delimiter", ",")
        .option("quote", '"')
        .option("mode", "FAILFAST")
        .option("enforceSchema", "false")
        .option("multiLine", "false")
        .option("encoding", "UTF-8")
        .load(source_read_path)
    )

    return source_df


# ============================================================
# 7. Validate source record count
# ============================================================

def validate_source_count(
    source_df,
    expected_record_count,
    logger
):

    source_count = source_df.count()

    logger.info(
        f"Source record count: {source_count}"
    )

    if source_count == 0:

        raise ValueError(
            "Source file contains no records"
        )

    if expected_record_count >= 0:

        if source_count != expected_record_count:

            raise ValueError(
                "Source record count mismatch. "
                f"Expected={expected_record_count}, "
                f"Actual={source_count}"
            )

    return source_count


# ============================================================
# 8. Standardize source schema
# ============================================================

def standardize_source_schema(source_df):

    standardized_df = source_df.select(

        F.col("subject_id")
        .cast("long")
        .alias("SUBJECT_ID"),

        F.col("gender")
        .alias("GENDER"),

        F.col("anchor_age")
        .cast("int")
        .alias("ANCHOR_AGE"),

        F.col("anchor_year")
        .cast("int")
        .alias("ANCHOR_YEAR"),

        F.col("anchor_year_group")
        .alias("ANCHOR_YEAR_GROUP"),

        F.to_date(
            F.when(
                F.trim(F.col("dod")) == "",
                F.lit(None)
            ).otherwise(F.col("dod")),
            "yyyy-MM-dd"
        ).alias("DOD")
    )

    return standardized_df


# ============================================================
# 9. Validate standardized data
# ============================================================

def validate_standardized_data(
    standardized_df,
    source_count,
    logger
):

    metrics = standardized_df.agg(

        F.count("*").alias("record_count"),

        F.count(
            F.when(
                F.col("SUBJECT_ID").isNull(),
                1
            )
        ).alias("null_key_count"),

        F.countDistinct(
            "SUBJECT_ID"
        ).alias("distinct_key_count"),

        F.count("ANCHOR_AGE").alias(
            "parsed_age_count"
        ),

        F.count("ANCHOR_YEAR").alias(
            "parsed_year_count"
        ),

        F.count("DOD").alias(
            "parsed_dod_count"
        )

    ).first()

    record_count = metrics["record_count"]

    null_key_count = metrics["null_key_count"]

    duplicate_key_count = (
        record_count
        - null_key_count
        - metrics["distinct_key_count"]
    )

    logger.info(
        f"Standardized record count: {record_count}"
    )

    logger.info(
        f"Null key count: {null_key_count}"
    )

    logger.info(
        f"Duplicate key count: {duplicate_key_count}"
    )

    if record_count != source_count:

        raise ValueError(
            "Source-to-transformation count mismatch"
        )

    if null_key_count > 0:

        raise ValueError(
            "Null patient business keys detected"
        )

    if duplicate_key_count > 0:

        raise ValueError(
            "Duplicate patient business keys detected"
        )

    return {
        "record_count": record_count,
        "null_key_count": null_key_count,
        "duplicate_key_count": duplicate_key_count
    }


# ============================================================
# 10. Execute AWS Glue Data Quality rules
# ============================================================

def execute_glue_data_quality(
    glue_context,
    standardized_df,
    args,
    logger
):

    source_dyf = DynamicFrame.fromDF(
        standardized_df,
        glue_context,
        "standardized_patients"
    )

    ruleset = """
        Rules = [
            IsComplete "SUBJECT_ID",
            IsUnique "SUBJECT_ID",
            RowCount > 0
        ]
    """

    results_path = (
        f"s3://{SOURCE_BUCKET}/validation/"
        f"data-quality/patients/"
        f"{args['batch_id']}/"
        f"{args['file_id']}/"
    )

    results = EvaluateDataQuality().process_rows(
        frame=source_dyf,
        ruleset=ruleset,
        publishing_options={
            "dataQualityEvaluationContext":
                "patients_staging_quality",
            "enableDataQualityCloudWatchMetrics":
                True,
            "enableDataQualityResultsPublishing":
                True,
            "resultsS3Prefix":
                results_path
        },
        additional_options={
            "performanceTuning.caching":
                "CACHE_NOTHING"
        }
    )

    rule_outcomes = results[
        EvaluateDataQuality
        .DATA_QUALITY_RULE_OUTCOMES_KEY
    ]

    failed_rules = rule_outcomes.filter(
        lambda row: row["Outcome"] != "Passed"
    ).count()

    logger.info(
        f"Failed data quality rules: {failed_rules}"
    )

    if failed_rules > 0:

        raise RuntimeError(
            "AWS Glue Data Quality validation failed"
        )

    logger.info(
        "AWS Glue Data Quality validation passed"
    )


# ============================================================
# 11. Add ingestion metadata
# ============================================================

def add_ingestion_metadata(
    standardized_df,
    args
):

    ingestion_timestamp = datetime.now(
        timezone.utc
    )

    enriched_df = (
        standardized_df

        .withColumn(
            "FILE_ID",
            F.lit(args["file_id"])
        )

        .withColumn(
            "BATCH_ID",
            F.lit(args["batch_id"])
        )

        .withColumn(
            "GLUE_JOB_RUN_ID",
            F.lit(args["JOB_RUN_ID"])
        )

        .withColumn(
            "SOURCE_FILE",
            F.lit(args["source_file"])
        )

        .withColumn(
            "LOAD_TYPE",
            F.lit(args["load_type"])
        )

        .withColumn(
            "INGESTION_TIMESTAMP",
            F.lit(
                ingestion_timestamp
            ).cast("timestamp")
        )
    )

    return enriched_df.select(
        *TARGET_COLUMNS
    )


# ============================================================
# 12. Write Snowflake staging table
# ============================================================

def write_to_snowflake(
    glue_context,
    enriched_df,
    logger
):

    target_dyf = DynamicFrame.fromDF(
        enriched_df,
        glue_context,
        "patients_staging"
    )

    logger.info(
        "Starting Snowflake staging write"
    )

    glue_context.write_dynamic_frame.from_options(

        frame=target_dyf,

        connection_type="snowflake",

        connection_options={

            "connectionName":
                SNOWFLAKE_CONNECTION,

            "sfDatabase":
                SNOWFLAKE_DATABASE,

            "sfSchema":
                SNOWFLAKE_SCHEMA,

            "sfRole":
                SNOWFLAKE_ROLE,

            "dbtable":
                SNOWFLAKE_TABLE,

            "column_mapping":
                "name",

            "column_mismatch_behavior":
                "error",

            "autopushdown":
                "on"
        },

        transformation_ctx=(
            "patients_staging_target"
        )
    )

    logger.info(
        "Snowflake staging write completed"
    )


# ============================================================
# 13. Main execution
# ============================================================

def main():

    args = get_runtime_arguments()

    args = validate_runtime_arguments(args)

    glue_context, spark, job = (
        initialize_glue_context(args)
    )

    logger = glue_context.get_logger()

    source_df = None
    standardized_df = None

    try:

        # 1. Log runtime configuration

        log_runtime_configuration(
            args,
            logger
        )

        # 2. Read source file

        source_df = read_source_file(
            spark,
            args["source_read_path"]
        )

        source_df.persist(
            StorageLevel.MEMORY_AND_DISK
        )

        # 3. Validate source count

        source_count = validate_source_count(
            source_df,
            args["expected_record_count"],
            logger
        )

        # 4. Standardize source schema

        standardized_df = (
            standardize_source_schema(
                source_df
            )
        )

        standardized_df.persist(
            StorageLevel.MEMORY_AND_DISK
        )

        # 5. Validate standardized data

        metrics = validate_standardized_data(
            standardized_df,
            source_count,
            logger
        )

        # 6. Execute Glue Data Quality

        execute_glue_data_quality(
            glue_context,
            standardized_df,
            args,
            logger
        )

        # 7. Add ingestion metadata

        enriched_df = add_ingestion_metadata(
            standardized_df,
            args
        )

        # 8. Write to Snowflake staging

        write_to_snowflake(
            glue_context,
            enriched_df,
            logger
        )

        # 9. Publish execution summary

        summary = {

            "batch_id":
                args["batch_id"],

            "file_id":
                args["file_id"],

            "glue_job_run_id":
                args["JOB_RUN_ID"],

            "source_record_count":
                source_count,

            "prepared_record_count":
                metrics["record_count"],

            "null_key_count":
                metrics["null_key_count"],

            "duplicate_key_count":
                metrics["duplicate_key_count"],

            "status":
                "STAGING_WRITE_COMPLETED"
        }

        logger.info(
            "INGESTION_SUMMARY: "
            + json.dumps(summary)
        )

        # 10. Commit Glue job

        job.commit()

        logger.info(
            "Patients staging ETL completed successfully"
        )

    except Exception as exc:

        logger.error(
            "Patients staging ETL failed. "
            f"Exception type: {type(exc).__name__}"
        )

        raise

    finally:

        if standardized_df is not None:
            standardized_df.unpersist()

        if source_df is not None:
            source_df.unpersist()


if __name__ == "__main__":
    main()
