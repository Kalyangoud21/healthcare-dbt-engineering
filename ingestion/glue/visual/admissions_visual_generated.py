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

    from awsglue.utils import getResolvedOptions
    from awsglue.dynamicframe import (
        DynamicFrame,
        DynamicFrameCollection
    )
    from pyspark.sql.functions import (
        lit,
        current_timestamp
    )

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
    glue_job_run_id = args["JOB_RUN_ID"]

    # 2. Validate runtime parameters
    if not batch_id.strip():
        raise ValueError("Batch ID cannot be empty")

    if not re.fullmatch(r"[a-fA-F0-9]{64}", file_id):
        raise ValueError("Invalid file ID")

    if load_type not in ("FULL", "INCREMENTAL"):
        raise ValueError("Invalid load type")

    if not source_file.startswith("s3://"):
        raise ValueError("Invalid source file path")

    # 3. Retrieve incoming DynamicFrame
    input_frame = dfc.select(list(dfc.keys())[0])
    df = input_frame.toDF()

    # 4. Dynamically retrieve source columns
    source_columns = df.columns

    metadata_columns = [
        "FILE_ID",
        "BATCH_ID",
        "GLUE_JOB_RUN_ID",
        "SOURCE_FILE",
        "LOAD_TYPE",
        "INGESTION_TIMESTAMP"
    ]

    # 5. Prevent metadata column conflicts
    if set(c.upper() for c in source_columns).intersection(
        metadata_columns
    ):
        raise ValueError("Metadata column conflict")

    # 6. Configure UTC timezone
    glueContext.spark_session.conf.set(
        "spark.sql.session.timeZone", "UTC"
    )

    # 7. Append ingestion metadata
    enriched_df = (
        df
        .withColumn("FILE_ID", lit(file_id))
        .withColumn("BATCH_ID", lit(batch_id))
        .withColumn(
            "GLUE_JOB_RUN_ID",
            lit(glue_job_run_id)
        )
        .withColumn("SOURCE_FILE", lit(source_file))
        .withColumn("LOAD_TYPE", lit(load_type))
        .withColumn(
            "INGESTION_TIMESTAMP",
            current_timestamp()
        )
        .select(*(source_columns + metadata_columns))
    )

    # 8. Convert back to DynamicFrame
    enriched_dyf = DynamicFrame.fromDF(
        enriched_df,
        glueContext,
        "enriched_data"
    )

    # 9. Return DynamicFrameCollection
    return DynamicFrameCollection(
        {"enrichedData": enriched_dyf},
        glueContext
    )   
args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Script generated for node S3 Landing Source
S3LandingSource_node1797613762900 = glueContext.create_dynamic_frame.from_options(format_options={"quoteChar": "\"", "withHeader": True, "separator": ",", "optimizePerformance": False}, connection_type="s3", format="csv", connection_options={"paths": ["s3://healthcare-de-dev-kalyan-2026/landing/mimic_iv/v2.2/hosp/admissions.csv.gz"], "recurse": True}, transformation_ctx="S3LandingSource_node1797613762900")

# Script generated for node Apply Mapping
ApplyMapping_node1797613876024 = ApplyMapping.apply(frame=S3LandingSource_node1797613762900, mappings=[("subject_id", "string", "SUBJECT_ID", "long"), ("hadm_id", "string", "HADM_ID", "long"), ("admittime", "string", "ADMITTIME", "timestamp"), ("dischtime", "string", "DISCHTIME", "timestamp"), ("deathtime", "string", "DEATHTIME", "timestamp"), ("admission_type", "string", "ADMISSION_TYPE", "string"), ("admit_provider_id", "string", "ADMIT_PROVIDER_ID", "string"), ("admission_location", "string", "ADMISSION_LOCATION", "string"), ("discharge_location", "string", "DISCHARGE_LOCATION", "string"), ("insurance", "string", "INSURANCE", "string"), ("language", "string", "LANGUAGE", "string"), ("marital_status", "string", "MARITAL_STATUS", "string"), ("race", "string", "RACE", "string"), ("edregtime", "string", "EDREGTIME", "timestamp"), ("edouttime", "string", "EDOUTTIME", "timestamp"), ("hospital_expire_flag", "string", "HOSPITAL_EXPIRE_FLAG", "int")], transformation_ctx="ApplyMapping_node1797613876024")

# Script generated for node Evaluate Data Quality
EvaluateDataQuality_node1797614183787_ruleset = """
    Rules = [
        IsComplete "SUBJECT_ID",
        IsComplete "HADM_ID",
        IsUnique "HADM_ID",
        RowCount > 0
    ]
"""

EvaluateDataQuality_node1797614183787 = EvaluateDataQuality().process_rows(frame=ApplyMapping_node1797613876024, ruleset=EvaluateDataQuality_node1797614183787_ruleset, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1797614183787", "enableDataQualityCloudWatchMetrics": True, "enableDataQualityResultsPublishing": True, "resultsS3Prefix": "s3://healthcare-de-dev-kalyan-2026/validation/data-quality/admissions/"}, additional_options={"observations.scope":"ALL","performanceTuning.caching":"CACHE_NOTHING"})

assert EvaluateDataQuality_node1797614183787[EvaluateDataQuality.DATA_QUALITY_RULE_OUTCOMES_KEY].filter(lambda x: x["Outcome"] == "Failed").count() == 0, "The job failed due to failing DQ rules for node: ApplyMapping_node1797613876024"

# Script generated for node originalData
originalData_node1797614893907 = SelectFromCollection.apply(dfc=EvaluateDataQuality_node1797614183787, key="originalData", transformation_ctx="originalData_node1797614893907")

# Script generated for node Add Ingestion Metadata
AddIngestionMetadata_node1797615280038 = MyTransform(glueContext, DynamicFrameCollection({"originalData_node1797614893907": originalData_node1797614893907}, glueContext))

# Script generated for node Select Enriched Data
SelectEnrichedData_node1797615545425 = SelectFromCollection.apply(dfc=AddIngestionMetadata_node1797615280038, key=list(AddIngestionMetadata_node1797615280038.keys())[0], transformation_ctx="SelectEnrichedData_node1797615545425")

# Script generated for node Snowflake Staging Target
SnowflakeStagingTarget_node1797615956296 = glueContext.write_dynamic_frame.from_options(frame=SelectEnrichedData_node1797615545425, connection_type="snowflake", connection_options={"autopushdown": "on", "column_mapping": "name", "postactions": "CALL HEALTHCARE_DEV.CONTROL.SP_FINALIZE_INGESTION(2);", "sfRole": "GLUE_DEV_ROLE", "dbtable": "ADMISSIONS_STAGE", "connectionName": "healthcare-dev-snowflake-connection", "preactions": "CALL HEALTHCARE_DEV.CONTROL.SP_PREPARE_INGESTION(2);", "sfDatabase": "HEALTHCARE_DEV", "sfSchema": "STAGING", "column_mismatch_behavior": "error"}, transformation_ctx="SnowflakeStagingTarget_node1797615956296")

job.commit()