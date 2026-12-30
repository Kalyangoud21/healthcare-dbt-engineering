# Healthcare Data Engineering Modernization

An independent data engineering portfolio project demonstrating
the modernization of traditional ETL workloads using AWS, Snowflake,
Python, dbt Cloud, and GitHub Actions.

## Technology Stack

| Technology | Purpose |
|---|---|
| Amazon S3 | Source data landing and storage |
| AWS Glue 5.0 | Metadata-driven Spark ETL |
| AWS Lambda | Serverless Snowflake connectivity |
| AWS Step Functions | Cloud orchestration (in progress) |
| AWS Secrets Manager | Secure credential management |
| AWS IAM | Cloud access control |
| Snowflake | Cloud data warehouse |
| dbt Cloud | SQL transformations, snapshots, testing and deployment |
| Python | Ingestion and orchestration framework |
| GitHub Actions | Continuous integration and deployment |

## Architecture

```mermaid
flowchart TD
    A[Amazon S3 Landing] --> C[AWS Glue ETL]
    B[Python Metadata-Driven Orchestrator] --> C
    B <--> D[Snowflake Control Tables]
    C --> E[Snowflake Staging]
    E --> F[Bronze Raw Tables]
    F --> G[dbt Cloud]
    G --> H[Silver Transformations]
    H --> I[Gold Dimensional Models]
    G --> J[Data Quality Tests]
    B --> D
    K[GitHub] --> L[GitHub Actions CI/CD]
    L --> G
```

The end-to-end pipeline has been successfully validated using
a Python orchestrator that initiates AWS Glue ingestion and triggers
dbt Cloud after successful Bronze ingestion.

AWS-hosted event-driven orchestration using Step Functions and
EventBridge is currently under development.

## Key Engineering Features

### Snowflake Platform Engineering

- DEV, QA and PROD environment isolation.
- Dedicated virtual warehouses and databases.
- Role-based access control.
- Service-account authentication using RSA key pairs.
- Bronze, Silver and Gold medallion architecture.

### Metadata-Driven Ingestion

A reusable ingestion framework supports multiple healthcare
entities through configuration rather than entity-specific
orchestration code.

Supported capabilities include:

- Dynamic source-to-target mapping.
- Full and incremental data loading.
- Dynamic S3 source discovery.
- SHA-256 file checksum validation.
- S3 object version tracking.
- Duplicate file prevention.
- Sequential multi-file ingestion.
- Schema drift handling.
- Source-to-target reconciliation.
- Staging cleanup.
- File and batch-level auditing.
- Failure handling and recovery procedures.

### dbt Transformations

Silver models implement:

- Data type standardization.
- Data cleansing.
- Business-key deduplication.
- Incremental processing.
- Data quality validation.
- Patient history tracking using dbt snapshots.

Gold models implement dimensional modeling for healthcare analytics.

| Model | Purpose |
|---|---|
| DIM_PATIENT | Patient dimension with historical records |
| DIM_DIAGNOSIS | Diagnosis reference dimension |
| DIM_DATE | Healthcare reporting calendar |
| FACT_ADMISSIONS | Hospital admission events |
| FACT_DIAGNOSIS | Patient diagnosis events |

### Data Quality

Automated validations include:

- Not-null and uniqueness tests.
- Relationship integrity tests.
- Duplicate business-key detection.
- Source-to-target record reconciliation.
- Date validation.
- Hash collision detection.
- SCD Type 2 current-record validation.

### CI/CD and DataOps

- Git feature-branch development workflow.
- Pull request-based code review.
- Automated dbt Cloud CI validation.
- Isolated pull request schemas.
- GitHub Actions-based continuous deployment.
- Environment-specific schema routing.
- dbt Cloud API-based execution and monitoring.

### End-to-End Orchestration

The Python orchestration framework:

1. Retrieves ingestion metadata.
2. Discovers and validates source files.
3. Registers batch and file-level control records.
4. Executes AWS Glue ingestion.
5. Finalizes Snowflake Bronze ingestion.
6. Automatically triggers dbt Cloud.
7. Monitors transformation execution.
8. Updates the pipeline audit log.

## Repository Structure

```text
healthcare-dbt-engineering/
├── .github/workflows/
├── docs/
├── infrastructure/
│   ├── aws/
│   └── snowflake/
├── ingestion/
│   └── glue/
├── orchestration/
│   ├── dbt_cloud/
│   └── lambda/
├── scripts/
├── tests/
└── transformation/
    └── dbt/
        ├── macros/
        ├── models/
        │   ├── sources/
        │   ├── silver/
        │   └── gold/
        ├── snapshots/
        └── tests/
```

## Validated Pipeline Results

Sample development environment reconciliation:

| Validation | Result |
|---|---:|
| Bronze patient records | 105 |
| Silver unique patient records | 104 |
| Patient snapshot records | 105 |
| Gold patient dimension records | 105 |
| Current patient records | 104 |
| Historical patient records | 1 |
| Remaining staging records | 0 |
| Duplicate files skipped in final test | 2 |
| Bronze ingestion status | SUCCESS |
| dbt transformation status | SUCCESS |

These are development-scale validation results, not production
workload performance benchmarks.

## Security and Data Privacy

- Credentials and private keys are managed outside source control.
- AWS Secrets Manager supports secure service authentication.
- Snowflake roles provide environment-specific access isolation.
- Restricted healthcare source datasets are not distributed
  through this repository.
- Synthetic data generators are provided for incremental ingestion
  and schema drift testing.
- Account-specific configuration must be supplied by the
  deploying user.

## Project Status

| Component | Status |
|---|---|
| Snowflake infrastructure | Completed |
| AWS S3 infrastructure | Completed |
| Metadata-driven AWS Glue ingestion | Validated |
| Incremental ingestion | Validated |
| Duplicate prevention | Validated |
| Schema drift handling | Validated |
| Batch and file-level auditing | Validated |
| dbt Silver transformations | Validated |
| dbt Gold dimensional models | Validated |
| SCD Type 2 implementation | Validated |
| GitHub CI/CD | Validated |
| Glue-to-dbt orchestration | Validated |
| Lambda Snowflake connectivity | Validated |
| Failure recovery framework | Implemented; further testing planned |
| AWS Step Functions orchestration | In progress |
| EventBridge automation | Planned |
| Power BI reporting | Planned |

## Author

**Kalyan Kalagotla**

Data Engineering | Cloud Data Platforms | Business Intelligence

This independent portfolio project demonstrates hands-on
implementation of cloud data engineering, data modeling,
ETL modernization, security, and DataOps practices.
