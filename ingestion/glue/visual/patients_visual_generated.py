import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrameCollection
from awsgluedq.transforms import EvaluateDataQuality
from awsglue.dynamicframe import DynamicFrame
from awsglue import DynamicFrame

# Script generated for node Add Ingestion Metadata
def MyTransform(glueContext, dfc) -> DynamicFrameCollection:
    import sys
    import re

    from datetime import datetime, timezone
    from awsglue.dynamicframe import (
        DynamicFrame,
        DynamicFrameCollection
    )
    from awsglue.utils import getResolvedOptions
    from pyspark.sql import functions as F

    # 1. Retrieve runtime parameters
    args = getResolvedOptions(
        sys.argv,
        [
            "batch_id",
            "file_id",
            "source_file",
            "load_type"
        ]
    )

    batch_id = args["batch_id"]
    file_id = args["file_id"]
    source_file = args["source_file"]
    load_type = args["load_type"].upper()
    job_run_id = args["JOB_RUN_ID"]

    # 2. Validate runtime parameters
    if load_type not in ("FULL", "INCREMENTAL"):
        raise ValueError("Invalid load type")

    if not re.fullmatch(r"[a-fA-F0-9]{64}", file_id):
        raise ValueError("Invalid SHA-256 file ID")

    if not batch_id.strip():
        raise ValueError("Batch ID cannot be empty")

    if not source_file.startswith("s3://"):
        raise ValueError("Invalid source file path")

    # 3. Establish UTC timestamp
    glueContext.spark_session.conf.set(
        "spark.sql.session.timeZone", "UTC"
    )

    ingestion_timestamp = datetime.now(timezone.utc)

    # 4. Retrieve input DynamicFrame
    input_dyf = dfc.select(list(dfc.keys())[0])

    df = input_dyf.toDF()

    # 5. Add ingestion metadata
    enriched_df = (
        df
        .withColumn(
            "FILE_ID",
            F.lit(file_id.lower())
        )
        .withColumn(
            "BATCH_ID",
            F.lit(batch_id)
        )
        .withColumn(
            "GLUE_JOB_RUN_ID",
            F.lit(job_run_id)
        )
        .withColumn(
            "SOURCE_FILE",
            F.lit(source_file)
        )
        .withColumn(
            "LOAD_TYPE",
            F.lit(load_type)
        )
        .withColumn(
            "INGESTION_TIMESTAMP",
            F.lit(ingestion_timestamp).cast("timestamp")
        )
    )

    # 6. Arrange columns to match Snowflake
    enriched_df = enriched_df.select(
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
    )

    # 7. Convert back to DynamicFrame
    output_dyf = DynamicFrame.fromDF(
        enriched_df,
        glueContext,
        "enriched_patients"
    )

    # 8. Return output collection
    return DynamicFrameCollection(
        {"enrichedData": output_dyf},
        glueContext
    )
args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Script generated for node S3 Landing Source
S3LandingSource_node1797459847365 = glueContext.create_dynamic_frame.from_options(format_options={"quoteChar": "\"", "withHeader": True, "separator": ",", "optimizePerformance": False}, connection_type="s3", format="csv", connection_options={"paths": ["s3://healthcare-de-dev-kalyan-2026/landing/mimic_iv/v2.2/hosp/patients.csv.gz"]}, transformation_ctx="S3LandingSource_node1797459847365")

# Script generated for node Standardize Source Schema
StandardizeSourceSchema_node1797460302787 = ApplyMapping.apply(frame=S3LandingSource_node1797459847365, mappings=[("subject_id", "string", "SUBJECT_ID", "long"), ("gender", "string", "GENDER", "string"), ("anchor_age", "string", "ANCHOR_AGE", "int"), ("anchor_year", "string", "ANCHOR_YEAR", "int"), ("anchor_year_group", "string", "ANCHOR_YEAR_GROUP", "string"), ("dod", "string", "DOD", "date")], transformation_ctx="StandardizeSourceSchema_node1797460302787")

# Script generated for node Validate Source Data Quality
ValidateSourceDataQuality_node1797460522068_ruleset = """
    Rules = [
        IsComplete "SUBJECT_ID",
        IsUnique "SUBJECT_ID",
        RowCount > 0
    ]
"""

ValidateSourceDataQuality_node1797460522068 = EvaluateDataQuality().process_rows(frame=StandardizeSourceSchema_node1797460302787, ruleset=ValidateSourceDataQuality_node1797460522068_ruleset, publishing_options={"dataQualityEvaluationContext": "ValidateSourceDataQuality_node1797460522068", "enableDataQualityCloudWatchMetrics": True, "enableDataQualityResultsPublishing": True, "resultsS3Prefix": "s3://healthcare-de-dev-kalyan-2026/validation/data-quality/patients/"}, additional_options={"performanceTuning.caching":"CACHE_NOTHING"})

assert ValidateSourceDataQuality_node1797460522068[EvaluateDataQuality.DATA_QUALITY_RULE_OUTCOMES_KEY].filter(lambda x: x["Outcome"] == "Failed").count() == 0, "The job failed due to failing DQ rules for node: StandardizeSourceSchema_node1797460302787"

# Script generated for node originalData
originalData_node1797460730223 = SelectFromCollection.apply(dfc=ValidateSourceDataQuality_node1797460522068, key="originalData", transformation_ctx="originalData_node1797460730223")

# Script generated for node Add Ingestion Metadata
AddIngestionMetadata_node1797462880549 = MyTransform(glueContext, DynamicFrameCollection({"originalData_node1797460730223": originalData_node1797460730223}, glueContext))

# Script generated for node Select Enriched Data
SelectEnrichedData_node1797463673190 = SelectFromCollection.apply(dfc=AddIngestionMetadata_node1797462880549, key=list(AddIngestionMetadata_node1797462880549.keys())[0], transformation_ctx="SelectEnrichedData_node1797463673190")

# Script generated for node Snowflake Staging Target
SnowflakeStagingTarget_node1797459145513 = glueContext.write_dynamic_frame.from_options(frame=SelectEnrichedData_node1797463673190, connection_type="snowflake", connection_options={"autopushdown": "on", "column_mapping": "name", "sfRole": "GLUE_DEV_ROLE", "dbtable": "PATIENTS_STAGE", "connectionName": "healthcare-dev-snowflake-connection", "preactions": "CREATE TABLE IF NOT EXISTS STAGING.PATIENTS_STAGE (INGESTION_TIMESTAMP timestamp, LOAD_TYPE string, SOURCE_FILE string, GLUE_JOB_RUN_ID string, BATCH_ID string, FILE_ID string, SUBJECT_ID VARCHAR, GENDER string, ANCHOR_AGE int, ANCHOR_YEAR int, ANCHOR_YEAR_GROUP string, DOD date);", "sfDatabase": "HEALTHCARE_DEV", "sfSchema": "STAGING", "column_mismatch_behavior": "error"}, transformation_ctx="SnowflakeStagingTarget_node1797459145513")

job.commit()