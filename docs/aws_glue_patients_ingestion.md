
# AWS Glue Healthcare Patients Ingestion

## 1. Objective

Implement a parameterized AWS Glue PySpark ingestion pipeline
for loading MIMIC-IV patient data from Amazon S3 into the
Snowflake healthcare Bronze layer.

The initial implementation validates source ingestion,
schema mapping, data quality and ingestion metadata.

Snowflake persistence will be implemented in the next phase.

## 2. Source Dataset

- Dataset: MIMIC-IV Clinical Database Demo v2.2
- Source platform: PhysioNet
- Source format: GZIP compressed CSV
- Source entity: Patients
- Expected records: 100
- Environment: DEV

Dataset reference:
https://physionet.org/content/mimic-iv-demo/2.2/

Database license: Open Database License (ODbL) v1.0.

The dataset contains de-identified historical clinical data.
Patient-level source records are not committed to GitHub.

## 3. Architecture

Amazon S3 Landing
    -> AWS Glue PySpark ETL
    -> Explicit Schema Mapping
    -> Source Data Quality Validation
    -> Bronze DataFrame Preparation
    -> S3 Validation Summary

Future integration:

Bronze DataFrame
    -> Snowflake Connector
    -> Snowflake Bronze Table
    -> dbt Silver and Gold Transformations

## 4. AWS Infrastructure

Region: us-east-2

S3 bucket:
healthcare-de-dev-kalyan-2026

Glue execution role:
AWSGlueServiceRole-Healthcare-DEV

Managed policy:
AWSGlueServiceRole

Custom inline policy:
HealthcareDEVGlueS3AccessPolicy

The custom S3 policy restricts healthcare project access
to the required source, script, temporary and validation
prefixes.

The AWS-managed policy contains additional permissions.
Account-wide least privilege has not been established.

## 5. Glue Runtime Configuration

| Property | Value |
|---|---|
| Glue version | 5.0 |
| Spark version | 3.5 |
| Language | Python 3 |
| Worker type | G.1X |
| Workers | 2 |
| Allocated DPUs | 2 |
| Timeout | 10 minutes |
| Retries | 0 |
| Maximum concurrency | 1 |
| Job bookmark | Disabled |
| Execution class | Standard |

## 6. Job Parameters

- environment
- source_path
- validation_path
- expected_record_count

The same script can be deployed across environments using
environment-specific runtime parameters and permissions.

## 7. Source Schema

| Column | Spark Type |
|---|---|
| subject_id | IntegerType |
| gender | StringType |
| anchor_age | IntegerType |
| anchor_year | IntegerType |
| anchor_year_group | StringType |
| dod | DateType |

Null date-of-death values are permitted.

## 8. Ingestion Metadata

| Column | Purpose |
|---|---|
| batch_id | Unique ingestion batch identifier |
| glue_job_run_id | AWS Glue execution identifier |
| source_file | Original source file location |
| ingestion_timestamp | UTC ingestion timestamp |

## 9. Data Quality Validation

The pipeline validates:

- Expected source record count
- Null patient identifiers
- Duplicate patient identifier groups
- Prepared Bronze DataFrame record count

The job fails when required source validation fails.

## 10. Execution Troubleshooting

The first execution failed during argument parsing.

Error:
ArgumentError: argument --JOB_RUN_ID:
conflicting option string: --JOB_RUN_ID

Root cause:
JOB_RUN_ID was explicitly registered in getResolvedOptions,
although AWS Glue already handles this internal argument.

Resolution:
Removed JOB_RUN_ID from the requested argument list while
retaining access through the returned arguments.

The corrected execution succeeded.

## 11. Successful Execution Results

Execution date: 2026-12-16

Execution duration: 1 minute 47 seconds

Batch ID:
5c965ead-bbfe-4aea-9a90-b639b9179c40

| Validation | Result |
|---|---|
| Expected records | 100 |
| Source records | 100 |
| Bronze prepared records | 100 |
| Null patient IDs | 0 |
| Duplicate patient ID groups | 0 |
| Record count difference | 0 |
| Validation status | PASS |

The generated JSON validation summary was inspected
and confirmed the above results.

## 12. Cost Management

- Two G.1X workers
- Ten-minute job timeout
- No automatic retries
- No scheduled execution
- Temporary S3 object lifecycle policy
- Validation output lifecycle policy

Actual AWS charges depend on billable runtime,
regional pricing and credit eligibility.

## 13. Deployment

Local script:
ingestion/glue/patients_ingestion.py

S3 script:
s3://healthcare-de-dev-kalyan-2026/scripts/glue/patients_ingestion.py

Current deployment method:
Manual deployment through AWS Glue Studio.

Future deployment method:
GitHub Actions CI/CD.

## 14. Current Limitations

- Snowflake target persistence is not implemented.
- Source-to-target database reconciliation is pending.
- Incremental processing is not implemented.
- Idempotent ingestion is not implemented.
- File-level processing control is pending.
- Failed validation JSON reporting is pending.
- Secrets Manager integration is pending.
- Automated infrastructure deployment is pending.
- Full negative IAM permission testing is pending.

## 15. Next Implementation Phase

1. Create Snowflake Bronze target table.
2. Generate RSA keys for SVC_GLUE_DEV.
3. Configure AWS Secrets Manager.
4. Configure Glue to Snowflake connectivity.
5. Extend the PySpark job to persist patient records.
6. Perform source-to-target reconciliation.
7. Implement incremental and idempotent ingestion.
8. Implement dbt Silver and Gold transformations.
