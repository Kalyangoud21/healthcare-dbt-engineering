
# AWS S3 Infrastructure Setup

## 1. Overview

This document describes the Amazon S3 infrastructure implemented
for the Healthcare Data Engineering project.

The S3 bucket serves as the source landing zone for synthetic
healthcare data that will be processed by AWS Glue and loaded
into Snowflake.

The project implements a Medallion architecture, with Bronze,
Silver and Gold layers maintained in Snowflake.

Implementation date: December 16, 2026

Environment: DEV

## 2. Architecture

```mermaid
flowchart TD
    A[Synthetic EMR/EHR Source Files] --> B[Amazon S3 Landing]
    B --> C[AWS Glue ETL]
    C --> D[Snowflake Bronze]
    C --> E[S3 Quarantine]
    C --> F[S3 Archive]
    D --> G[dbt Silver Models]
    G --> H[dbt Gold Models]
    H --> I[Power BI]
```

The diagram represents the planned end-to-end architecture.
Only the S3 infrastructure has been implemented in this module.

## 3. AWS Environment

| Property | Value |
|---|---|
| AWS Region | US East Ohio |
| Region Code | us-east-2 |
| Environment | DEV |
| Provisioning Method | AWS Management Console |
| Data Classification | Synthetic Healthcare Data |

The existing AWS account is reused for this project.

Healthcare resources are logically separated from other
projects using dedicated resources, tags and IAM policies.

IAM execution role configuration is pending.

## 4. S3 Bucket Configuration

| Property | Value |
|---|---|
| Bucket Name | healthcare-de-dev-kalyan-2026 |
| Bucket Type | General Purpose |
| Region | us-east-2 |
| Versioning | Enabled |
| Object Ownership | Bucket Owner Enforced |
| Default Encryption | SSE-S3 |
| Default Storage Class | STANDARD |
| Public Access | Blocked |
| ACLs | Disabled |
| Object Lock | Disabled |
| Transfer Acceleration | Disabled |
| Requester Pays | Disabled |
| Static Website Hosting | Disabled |
| EventBridge | Disabled |
| Server Access Logging | Disabled |
| Bucket ABAC | Disabled |
| MFA Delete | Disabled |

### 4.1 Bucket ARN

arn:aws:s3:::healthcare-de-dev-kalyan-2026

### 4.2 Bucket URI

s3://healthcare-de-dev-kalyan-2026/

## 5. Resource Tags

| Key | Value |
|---|---|
| Project | HealthcareDataEngineering |
| Environment | DEV |
| Owner | Kalyan |
| ManagedBy | Manual |

Tag values are case-sensitive.

Consistent resource tagging supports resource identification,
governance and future cost allocation reporting.

Cost allocation tag activation is not part of this module.

## 6. S3 Prefix Architecture

```text
healthcare-de-dev-kalyan-2026/
├── landing/
│   └── patients/
├── archive/
│   └── patients/
├── quarantine/
│   └── patients/
├── scripts/
│   └── glue/
├── temp/
└── validation/
    └── smoke-test/
```

Amazon S3 uses a flat object storage architecture.
Folders represent logical object key prefixes.

### 6.1 Prefix Responsibilities

| Prefix | Responsibility |
|---|---|
| landing/ | Incoming source files |
| archive/ | Successfully processed source files |
| quarantine/ | Rejected or invalid source files |
| scripts/ | AWS Glue ETL scripts |
| temp/ | Temporary processing files |
| validation/ | Smoke test and reconciliation output |

### 6.2 Patient Source Path

s3://healthcare-de-dev-kalyan-2026/landing/patients/

### 6.3 Glue Script Path

s3://healthcare-de-dev-kalyan-2026/scripts/glue/

### 6.4 Glue Temporary Path

s3://healthcare-de-dev-kalyan-2026/temp/

### 6.5 Smoke Test Output Path

s3://healthcare-de-dev-kalyan-2026/validation/smoke-test/

## 7. Security Configuration

### 7.1 Public Access Protection

All four S3 Block Public Access settings are enabled:

- BlockPublicAcls
- IgnorePublicAcls
- BlockPublicPolicy
- RestrictPublicBuckets

Public access is not required for this project.

### 7.2 Object Ownership

Bucket Owner Enforced is enabled.

Access Control Lists are disabled. Object access is managed
through applicable IAM and resource-based policies.

### 7.3 Encryption at Rest

Server-side encryption with Amazon S3 managed keys
(SSE-S3) is enabled.

The encryption algorithm is AES256.

Customer-managed KMS encryption may be evaluated in a
future security enhancement.

### 7.4 Bucket Policy

No custom bucket policy is currently configured.

A dedicated AWS Glue execution role will be created with
least-privilege permissions for the required S3 prefixes.

Effective Glue access will be validated separately.

### 7.5 Cross-Origin Resource Sharing

No CORS configuration is required because the pipeline
does not involve browser-based cross-origin access.

## 8. Lifecycle Management

Lifecycle rules manage temporary data, previous object
versions and incomplete multipart uploads.

| Rule | Scope | Action | Days |
|---|---|---|---:|
| expire-temp-files | temp/ | Current version expiration | 7 |
| expire-validation-files | validation/ | Current version expiration | 14 |
| expire-quarantine-files | quarantine/ | Current version expiration | 30 |
| expire-noncurrent-versions | Entire bucket | Noncurrent version deletion | 30 |
| abort-incomplete-multipart-uploads | Entire bucket | Abort incomplete uploads | 7 |

The final rule also removes expired object delete markers.

### 8.1 Current Object Expiration

Because bucket versioning is enabled, expiration of a
current object normally creates a delete marker.

The previous object version becomes noncurrent and remains
recoverable until it is permanently deleted.

### 8.2 Noncurrent Version Expiration

Noncurrent versions become eligible for permanent deletion
after 30 days as noncurrent versions.

This rule applies to all prefixes, including landing,
archive and scripts.

Current versions of landing, archive and script files
have no configured automatic expiration.

### 8.3 Incomplete Multipart Uploads

Incomplete multipart uploads become eligible for cleanup
seven days after initiation.

This prevents abandoned upload parts from accumulating
unnecessary storage costs.

### 8.4 Lifecycle Considerations

Lifecycle processing is asynchronous.

Empty folder marker objects under expiring prefixes may
also be removed.

The retention periods are intended for synthetic DEV data
and are not production healthcare retention requirements.

## 9. Cost Management

The following design decisions help control AWS costs:

- Reuse the existing AWS account.
- Use S3 Standard storage for actively processed files.
- Use SSE-S3 encryption.
- Expire temporary processing files.
- Expire validation and quarantine files.
- Remove noncurrent object versions.
- Abort incomplete multipart uploads.
- Avoid unnecessary transfer acceleration.
- Enable additional monitoring only when required.

AWS Glue execution, Secrets Manager, storage and other
services may generate usage charges.

AWS credits and budgets must be monitored separately.
Budgets are not hard spending limits.

## 10. Infrastructure Configuration Files

### 10.1 Bucket Configuration

File:

infrastructure/aws/s3/01_bucket_configuration.json

Purpose:

Documents the intended bucket configuration, tags,
security settings and object key prefixes.

This file is a configuration reference and is not a
directly deployable AWS API request.

### 10.2 Lifecycle Configuration

File:

infrastructure/aws/s3/02_lifecycle_configuration.json

Purpose:

Documents the lifecycle rules using the AWS S3 Lifecycle
API configuration structure.

The file is not automatically deployed by Git commits.

## 11. Validation Results

| Validation | Result |
|---|---|
| Bucket creation | PASS |
| AWS Region | PASS |
| Versioning | PASS |
| Default encryption | PASS |
| Block public access | PASS |
| Object ownership | PASS |
| ACL configuration | PASS |
| Resource tags | Confirmed |
| Root prefixes | 6 created |
| Subfolders | 5 created |
| Lifecycle rules | 5 created |
| Bucket JSON syntax | PASS |
| Lifecycle JSON syntax | PASS |
| Local lifecycle rule count | 5 |
| Local lifecycle rule status | All enabled |
| Configuration file persistence | PASS |

Bucket properties and permissions were reviewed using
AWS Management Console screenshots.

Prefix creation, tag correction and lifecycle rule creation
were confirmed by the project developer.

The JSON configuration files were validated locally
using PowerShell ConvertFrom-Json.

## 12. Validation Limitations

The following validations are pending:

- Automated comparison of local configuration with AWS.
- Independent verification of saved lifecycle rules.
- Actual lifecycle expiration and deletion behavior.
- AWS Glue execution role permissions.
- AWS Glue job execution.
- Snowflake connectivity and authentication.
- End-to-end source-to-target reconciliation.

The current configuration is intended for learning with
synthetic data and does not establish HIPAA compliance.

## 13. Future Enhancements

- Infrastructure as Code using Terraform or CloudFormation.
- Environment-specific DEV, QA and PROD configuration.
- Dedicated least-privilege Glue execution roles.
- AWS Secrets Manager integration.
- Snowflake RSA key-pair authentication.
- AWS Glue ETL job monitoring.
- CloudWatch logging and alerting.
- EventBridge-based orchestration.
- Automated infrastructure configuration validation.
- CI/CD deployment pipelines.
- Advanced encryption and audit controls.

## 14. Git Branch

feature/aws-glue-snowflake-ingestion

All S3 infrastructure configuration and documentation
will be maintained in version control.

## 15. Implementation Status

S3 infrastructure provisioning: Completed

Local configuration validation: Completed

Infrastructure documentation: Completed

Git commit and push: Pending

Next module: Synthetic healthcare patient source data
