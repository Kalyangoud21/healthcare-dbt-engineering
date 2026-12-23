"""Metadata-driven AWS Glue 5.0 Spark ETL. DEV, S3 CSV/GZIP -> Snowflake staging.

The external orchestrator owns registration, preparation, finalization,
and recovery. This script does not execute any ingestion stored procedures.
"""
import csv
import gzip
import json
import re
import sys
import uuid
from datetime import datetime, timezone
from urllib.parse import urlparse

import boto3
from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark import StorageLevel
from pyspark.context import SparkContext
from pyspark.sql import functions as F

CONNECTION_NAME = "healthcare-dev-snowflake-connection"
DATABASE = "HEALTHCARE_DEV"
ROLE = "GLUE_DEV_ROLE"
BUCKET = "healthcare-de-dev-kalyan-2026"
ACCOUNT = "277659481370"
METADATA = (
    "FILE_ID", "BATCH_ID", "GLUE_JOB_RUN_ID", "SOURCE_FILE",
    "LOAD_TYPE", "INGESTION_TIMESTAMP"
)
SUPPORTED_TYPES = {
    "string": "string", "long": "bigint", "integer": "int",
    "date": "date", "timestamp": "timestamp"
}


def identifier(value):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Z_][A-Z0-9_]*", value):
        raise ValueError("Invalid Snowflake identifier in configuration")
    return value


def parse_source(path):
    parsed = urlparse(path)
    key = parsed.path.removeprefix("/")
    if (
        parsed.scheme != "s3" or parsed.netloc != BUCKET
        or not key.startswith("landing/")
        or parsed.query or parsed.fragment or parsed.params
        or not re.fullmatch(r"[A-Za-z0-9_./=-]+", key)
        or any(part in {"", ".", ".."} for part in key.rstrip("/").split("/"))
    ):
        raise ValueError("Source outside supported DEV landing location")
    return key


def read_configuration(glue, config_id):
    # config_id is converted to a positive integer before building SQL.
    query = f"""
        SELECT CONFIG_ID, SOURCE_ENTITY, FULL_LOAD_PATH, INCREMENTAL_LOAD_PATH,
               FILE_FORMAT, COMPRESSION_TYPE, HAS_HEADER, FIELD_DELIMITER,
               TARGET_DATABASE, TARGET_SCHEMA, TARGET_TABLE,
               STAGING_SCHEMA, STAGING_TABLE, WRITE_MODE,
               TO_JSON(COLUMN_MAPPING) AS COLUMN_MAPPING,
               TO_JSON(BUSINESS_KEYS) AS BUSINESS_KEYS,
               EXPECTED_FULL_COUNT, VALIDATE_NULL_KEYS, VALIDATE_DUPLICATE_KEYS
        FROM HEALTHCARE_DEV.CONTROL.INGESTION_CONFIG
        WHERE CONFIG_ID = {config_id} AND IS_ENABLED = TRUE
    """
    result = glue.create_dynamic_frame.from_options(
        connection_type="snowflake",
        connection_options={
            "connectionName": CONNECTION_NAME, "sfDatabase": DATABASE,
            "sfSchema": "CONTROL", "sfRole": ROLE, "autopushdown": "on",
            "query": query
        },
        transformation_ctx="read_configuration"
    ).toDF()
    rows = result.limit(2).collect()
    if len(rows) != 1:
        raise RuntimeError("Expected exactly one enabled configuration")
    return {k.upper(): v for k, v in rows[0].asDict().items()}


def validate_configuration(config, source, load_type):
    if (
        config["TARGET_DATABASE"] != DATABASE
        or config["TARGET_SCHEMA"] != "BRONZE"
        or config["STAGING_SCHEMA"] != "STAGING"
        or config["WRITE_MODE"] != "APPEND"
        or config["FILE_FORMAT"] != "CSV"
        or config["COMPRESSION_TYPE"] != "GZIP"
        or config["HAS_HEADER"] is not True
        or not isinstance(config["FIELD_DELIMITER"], str)
        or len(config["FIELD_DELIMITER"]) != 1
        or config["FIELD_DELIMITER"] in {'\n', '\r', '"'}
    ):
        raise ValueError("Unsupported ingestion configuration")
    identifier(config["TARGET_TABLE"])
    identifier(config["STAGING_TABLE"])

    key = parse_source(source)
    configured_path = (
        config["FULL_LOAD_PATH"] if load_type == "FULL"
        else config["INCREMENTAL_LOAD_PATH"]
    )
    configured_key = parse_source(configured_path)
    if load_type == "FULL":
        valid = key == configured_key
    else:
        valid = configured_key.endswith("/") and key.startswith(configured_key)
    if not valid or not key.endswith(".csv.gz"):
        raise ValueError("Runtime source does not match configured load path")

    mapping = json.loads(config["COLUMN_MAPPING"])
    keys = json.loads(config["BUSINESS_KEYS"])
    if not isinstance(mapping, list) or not mapping:
        raise ValueError("Empty column mapping")
    if not isinstance(keys, list) or not keys or not all(isinstance(k, str) for k in keys):
        raise ValueError("Invalid business keys")
    if len(set(keys)) != len(keys):
        raise ValueError("Duplicate configured business keys")
    for field in mapping:
        if (
            not isinstance(field, dict)
            or type(field.get("ordinal")) is not int
            or field["ordinal"] <= 0
            or type(field.get("nullable")) is not bool
            or not isinstance(field.get("source_column"), str)
            or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", field["source_column"])
            or field.get("spark_type") not in SUPPORTED_TYPES
        ):
            raise ValueError("Invalid configured column mapping")
        if identifier(field["target_column"]) in METADATA:
            raise ValueError("Mapping conflicts with ingestion metadata")
    mapping.sort(key=lambda field: field["ordinal"])
    if [m["ordinal"] for m in mapping] != list(range(1, len(mapping) + 1)):
        raise ValueError("Mapping ordinals must be consecutive and unique")
    sources = [m["source_column"] for m in mapping]
    targets = [m["target_column"] for m in mapping]
    if len(set(s.lower() for s in sources)) != len(sources) or len(set(targets)) != len(targets):
        raise ValueError("Duplicate mapped columns")
    source_to_target = dict(zip(sources, targets))
    if not all(k in source_to_target for k in keys):
        raise ValueError("Business key is missing from mapping")
    for flag in ("VALIDATE_NULL_KEYS", "VALIDATE_DUPLICATE_KEYS"):
        if type(config[flag]) is not bool:
            raise ValueError("Invalid data quality configuration flag")
    return mapping, [source_to_target[k] for k in keys]


def read_header(s3, source, delimiter, version):
    # Read only the gzip header row from the registered object version.
    body = s3.get_object(
        Bucket=BUCKET, Key=parse_source(source), VersionId=version,
        ExpectedBucketOwner=ACCOUNT
    )["Body"]
    try:
        with gzip.GzipFile(fileobj=body) as stream:
            header = stream.readline(65537)
        if not header or len(header) > 65536:
            raise ValueError("Missing or oversized CSV header")
        names = next(csv.reader([header.decode("utf-8-sig")], delimiter=delimiter, strict=True))
    finally:
        body.close()
    if any(not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", n) for n in names):
        raise ValueError("Unsupported CSV header name")
    if len(set(n.lower() for n in names)) != len(names):
        raise ValueError("Duplicate CSV header columns")
    return names


def verify_version(s3, source, version):
    head = s3.head_object(
        Bucket=BUCKET, Key=parse_source(source), ExpectedBucketOwner=ACCOUNT
    )
    if head.get("VersionId") != version:
        raise RuntimeError("Source version changed; ingestion stopped")


def read_and_map(spark, s3, config, source, version, mapping):
    verify_version(s3, source, version)
    names = read_header(s3, source, config["FIELD_DELIMITER"], version)
    mapped_names = [field["source_column"] for field in mapping]
    missing = sorted(set(mapped_names) - set(names))
    extras = [name for name in names if name not in mapped_names]
    if missing:
        raise ValueError(f"Missing mapped source columns: {missing}")
    print(f"SOURCE_COLUMNS: {names}")
    print(f"EXTRA_COLUMNS_IGNORED: {extras}")

    # Spark reads the current object path. The object must stay immutable
    # for the entire run; version checks bracket the read and write.
    data = (
        spark.read.option("header", "true")
        .option("inferSchema", "false")
        .option("sep", config["FIELD_DELIMITER"])
        .option("mode", "FAILFAST")
        .option("multiLine", "true")
        .option("quote", '"')
        .option("escape", '"')
        .csv(source)
    )
    if data.columns != names:
        raise RuntimeError("Spark header does not match validated CSV header")

    expressions = []
    invalid_flags = []
    for i, field in enumerate(mapping):
        name = field["source_column"]
        dtype = SUPPORTED_TYPES[field["spark_type"]]
        raw = F.col(name)
        nonblank = raw.isNotNull() & (F.length(F.trim(raw)) > 0)
        if dtype == "string":
            typed = F.when(nonblank, raw).otherwise(F.lit(None).cast("string"))
        else:
            typed = F.expr(f"try_cast(trim(`{name}`) as {dtype})")
            invalid_flags.append(
                (F.when(nonblank & typed.isNull(), 1).otherwise(0))
                .alias(f"_INVALID_{i}")
            )
        expressions.append(typed.alias(field["target_column"]))

    checked = data.select(*expressions, *invalid_flags).persist(StorageLevel.MEMORY_AND_DISK)
    return checked, [f"_INVALID_{i}" for i, field in enumerate(mapping)
                     if field["spark_type"] != "string"]


def validate_records(checked, flags, mapping, keys, config, load_type):
    nonnullable = [m["target_column"] for m in mapping if not m["nullable"]]
    metrics = [F.count(F.lit(1)).alias("_ROW_COUNT")]
    metrics += [F.sum(F.col(flag)).alias(flag) for flag in flags]
    metrics += [
        F.sum(F.when(F.col(name).isNull(), 1).otherwise(0)).alias(f"_NULL_{i}")
        for i, name in enumerate(nonnullable)
    ]
    row = checked.agg(*metrics).first().asDict()
    count = row["_ROW_COUNT"]
    print(f"SOURCE_RECORD_COUNT: {count}")
    if not count:
        raise RuntimeError("Empty source file")
    if any(row[flag] for flag in flags):
        raise RuntimeError("Source contains invalid values for mapped data types")
    if any(row[f"_NULL_{i}"] for i in range(len(nonnullable))):
        raise RuntimeError("Source contains nulls in non-nullable mapped columns")

    if config["VALIDATE_NULL_KEYS"]:
        null_key = F.lit(False)
        for key in keys:
            null_key = null_key | F.col(key).isNull()
        if checked.filter(null_key).limit(1).count():
            raise RuntimeError("Null business key found")
    if config["VALIDATE_DUPLICATE_KEYS"]:
        # A composite key must be unique as a tuple, not per column.
        if checked.groupBy(*keys).count().filter(F.col("count") > 1).limit(1).count():
            raise RuntimeError("Duplicate business key found within source file")
    expected = config["EXPECTED_FULL_COUNT"]
    if load_type == "FULL" and expected is not None and count != int(expected):
        raise RuntimeError("FULL source count does not match configured expectation")
    print(f"DATA_QUALITY_PASSED: rows={count}; business_keys={keys}")
    return count


def write_staging(glue, checked, mapping, config, args):
    target = identifier(config["STAGING_TABLE"])
    # Check existence/select permission before writing; no DDL hooks.
    probe = glue.create_dynamic_frame.from_options(
        connection_type="snowflake",
        connection_options={
            "connectionName": CONNECTION_NAME, "sfDatabase": DATABASE,
            "sfSchema": "STAGING", "sfRole": ROLE, "autopushdown": "on",
            "query": f"SELECT * FROM {DATABASE}.STAGING.{target} WHERE 1=0"
        },
        transformation_ctx="check_staging"
    ).toDF()
    names = [m["target_column"] for m in mapping] + list(METADATA)
    if set(probe.columns) != set(names):
        raise RuntimeError("Existing staging schema does not match mapping and metadata")

    df = checked.select(*[m["target_column"] for m in mapping])
    values = {
        "FILE_ID": args["file_id"], "BATCH_ID": args["batch_id"],
        "GLUE_JOB_RUN_ID": args["JOB_RUN_ID"], "SOURCE_FILE": args["source_file"],
        "LOAD_TYPE": args["load_type"]
    }
    for key, value in values.items():
        df = df.withColumn(key, F.lit(value))
    df = df.withColumn("INGESTION_TIMESTAMP",
                       F.lit(datetime.now(timezone.utc)).cast("timestamp"))
    df = df.select(*names)
    glue.write_dynamic_frame.from_options(
        frame=DynamicFrame.fromDF(df, glue, "staging_data"),
        connection_type="snowflake",
        connection_options={
            "connectionName": CONNECTION_NAME, "sfDatabase": DATABASE,
            "sfSchema": "STAGING", "sfRole": ROLE, "dbtable": target,
            "autopushdown": "on", "column_mapping": "name",
            "column_mismatch_behavior": "error"
        },
        transformation_ctx="write_staging"
    )
    print(f"STAGING_WRITE_COMPLETED: {DATABASE}.STAGING.{target}")


def main():
    args = getResolvedOptions(sys.argv, [
        "JOB_NAME", "config_id", "batch_id", "file_id", "load_type",
        "source_file", "source_version_id"
    ])
    config_id = int(args["config_id"])
    args["load_type"] = args["load_type"].upper()
    if (
        config_id <= 0 or args["load_type"] not in {"FULL", "INCREMENTAL"}
        or not re.fullmatch(r"[a-f0-9]{64}", args["file_id"])
        or not args.get("JOB_RUN_ID")
        or not args["source_version_id"] or args["source_version_id"] == "null"
    ):
        raise ValueError("Invalid Glue runtime parameters")
    uuid.UUID(args["batch_id"])
    source = args["source_file"]
    version = args["source_version_id"]

    glue = GlueContext(SparkContext.getOrCreate())
    spark = glue.spark_session
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.caseSensitive", "true")
    spark.conf.set("spark.sql.csv.parser.columnPruning.enabled", "false")
    job = Job(glue)
    job.init(args["JOB_NAME"], args)
    s3 = boto3.client("s3")
    config = read_configuration(glue, config_id)
    mapping, keys = validate_configuration(config, source, args["load_type"])
    print(f"INGESTION_CONFIG: {config_id}; entity={config['SOURCE_ENTITY']}")
    checked, flags = read_and_map(spark, s3, config, source, version, mapping)
    try:
        validate_records(checked, flags, mapping, keys, config, args["load_type"])
        verify_version(s3, source, version)
        write_staging(glue, checked, mapping, config, args)
        verify_version(s3, source, version)
        job.commit()
    finally:
        checked.unpersist()


if __name__ == "__main__":
    main()
