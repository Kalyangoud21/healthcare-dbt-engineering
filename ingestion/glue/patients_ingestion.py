
import sys
import uuid

from datetime import datetime, timezone

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions

from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType,
    DateType
)


# =========================================================
# 1. Retrieve runtime parameters
# =========================================================

args = getResolvedOptions(
    sys.argv,
    [
        "JOB_NAME",
        "environment",
        "source_path",
        "validation_path",
        "expected_record_count"
    ]
)

job_name = args["JOB_NAME"]
job_run_id = args["JOB_RUN_ID"]
environment = args["environment"]
source_path = args["source_path"]
validation_path = args["validation_path"]
expected_record_count = int(args["expected_record_count"])

batch_id = str(uuid.uuid4())

ingestion_timestamp = datetime.now(timezone.utc)


# =========================================================
# 2. Initialize Spark and Glue contexts
# =========================================================

sc = SparkContext.getOrCreate()

glue_context = GlueContext(sc)

spark = glue_context.spark_session

spark.conf.set("spark.sql.session.timeZone", "UTC")

logger = glue_context.get_logger()

job = Job(glue_context)

job.init(job_name, args)

logger.info(f"Job name: {job_name}")
logger.info(f"Environment: {environment}")
logger.info(f"Job run ID: {job_run_id}")
logger.info(f"Batch ID: {batch_id}")
logger.info(f"Source path: {source_path}")


# =========================================================
# 3. Define source schema
# =========================================================

patient_schema = StructType([
    StructField("subject_id", IntegerType(), True),
    StructField("gender", StringType(), True),
    StructField("anchor_age", IntegerType(), True),
    StructField("anchor_year", IntegerType(), True),
    StructField("anchor_year_group", StringType(), True),
    StructField("dod", DateType(), True)
])


# =========================================================
# 4. Read source file from S3
# =========================================================

logger.info("Reading patient source file from S3")

patients_df = (
    spark.read
    .option("header", "true")
    .option("mode", "FAILFAST")
    .option("enforceSchema", "false")
    .option("dateFormat", "yyyy-MM-dd")
    .schema(patient_schema)
    .csv(source_path)
)

patients_df.cache()

patients_df.printSchema()


# =========================================================
# 5. Perform essential data quality checks
# =========================================================

source_record_count = patients_df.count()

null_subject_count = (
    patients_df
    .filter(F.col("subject_id").isNull())
    .count()
)

duplicate_subject_count = (
    patients_df
    .groupBy("subject_id")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

logger.info(
    f"Source record count: {source_record_count}"
)

logger.info(
    f"Null subject IDs: {null_subject_count}"
)

logger.info(
    f"Duplicate subject ID groups: {duplicate_subject_count}"
)

if source_record_count != expected_record_count:
    raise ValueError(
        f"Record count mismatch. "
        f"Expected: {expected_record_count}, "
        f"Actual: {source_record_count}"
    )

if null_subject_count > 0:
    raise ValueError("Null subject IDs detected.")

if duplicate_subject_count > 0:
    raise ValueError("Duplicate subject IDs detected.")

logger.info("Source data quality validation passed")


# =========================================================
# 6. Add ingestion metadata
# =========================================================

bronze_df = (
    patients_df
    .withColumn("batch_id", F.lit(batch_id))
    .withColumn("glue_job_run_id", F.lit(job_run_id))
    .withColumn("source_file", F.lit(source_path))
    .withColumn(
        "ingestion_timestamp",
        F.lit(ingestion_timestamp).cast("timestamp")
    )
)

bronze_record_count = bronze_df.count()

logger.info(
    f"Bronze prepared record count: {bronze_record_count}"
)

bronze_df.printSchema()


# =========================================================
# 7. Generate validation summary
# =========================================================

validation_data = [{
    "job_name": job_name,
    "job_run_id": job_run_id,
    "environment": environment,
    "batch_id": batch_id,
    "source_file": source_path,
    "expected_record_count": expected_record_count,
    "source_record_count": source_record_count,
    "bronze_prepared_record_count": bronze_record_count,
    "null_subject_count": null_subject_count,
    "duplicate_subject_count": duplicate_subject_count,
    "validation_status": "PASS",
    "ingestion_timestamp": ingestion_timestamp.isoformat()
}]

validation_df = spark.createDataFrame(validation_data)

output_path = (
    f"{validation_path.rstrip('/')}/"
    f"batch_id={batch_id}/"
)

(
    validation_df
    .coalesce(1)
    .write
    .mode("errorifexists")
    .json(output_path)
)

logger.info(
    f"Validation summary written to: {output_path}"
)


# =========================================================
# 8. Complete Glue job
# =========================================================

patients_df.unpersist()

job.commit()

logger.info("Patient ingestion preparation completed successfully")
