
# dbt Cloud Personal Development Environment

## 1. Overview

This document describes the implementation and validation of
the personal dbt Cloud development environment for the
Healthcare Data Engineering project.

The solution integrates dbt Cloud with Snowflake and GitHub
while maintaining separate identities for interactive
development and automated deployment.

Implementation date: December 15, 2026

## 2. Objectives

- Establish a dedicated personal development identity.
- Implement independent RSA key-pair authentication.
- Separate personal and automated deployment credentials.
- Restrict personal developer access to DEV resources.
- Establish a personal dbt development namespace.
- Integrate dbt Cloud with the private GitHub repository.
- Automate security and functional permission validation.
- Prepare the environment for dbt model development.

## 3. Architecture

```mermaid
flowchart TD
    A[Developer] --> B[dbt Cloud Studio]
    B --> C[KALYAN_DBT_DEV]
    C --> D[DATA_ENGINEER_DEV_ROLE]
    D --> E[DEV_WH]
    D --> F[HEALTHCARE_DEV]
    F --> G[DBT_KALYAN]
    F --> H[BRONZE]
    F --> I[SILVER]
    F --> J[GOLD]
    B <--> K[Private GitHub Repository]
```

Personal development uses a dedicated Snowflake identity.

Automated deployment uses separate service accounts and
environment-specific roles.

## 4. Snowflake Configuration

| Component | Configuration |
|---|---|
| Cloud provider | AWS |
| Region | US East 2 - Ohio |
| Development user | KALYAN_DBT_DEV |
| User type | PERSON |
| Default role | DATA_ENGINEER_DEV_ROLE |
| Warehouse | DEV_WH |
| Database | HEALTHCARE_DEV |
| Development schema | DBT_KALYAN |
| Authentication | RSA key pair |
| Secondary roles | None |

The personal development user does not have administrative
roles or automated deployment roles assigned directly.

## 5. Identity Separation

| Identity | Role | Purpose |
|---|---|---|
| KALYAN_DBT_DEV | DATA_ENGINEER_DEV_ROLE | Personal development |
| SVC_DBT_DEV | DBT_DEV_ROLE | Automated DEV execution |
| SVC_DBT_QA | DBT_QA_ROLE | Automated QA execution |
| SVC_DBT_PROD | DBT_PROD_ROLE | Automated PROD execution |

Each identity has an independently generated RSA key pair.

Personal development credentials must not be reused for
automated deployment.

Automated dbt deployment configuration remains pending.

## 6. RSA Key-Pair Authentication

The personal development RSA key pair was generated using
OpenSSL.

Key configuration:

- Algorithm: RSA
- Key size: 2048 bits
- Private key format: Encrypted PKCS#8
- Private key encryption: AES-256-CBC
- Public key format: PEM

Local key storage:

```text
%LOCALAPPDATA%\healthcare-dbt-engineering\keys\
    kalyan_dbt_cloud_private_key.p8
    kalyan_dbt_cloud_public_key.pub
```

Private keys are stored outside the Git repository and
OneDrive project directory.

The public key was registered with the Snowflake user.

The local public key fingerprint was calculated using
SHA-256 and compared with the Snowflake RSA_PUBLIC_KEY_FP
property.

Validation result: PASS

The local and registered public key fingerprints matched.

Private keys and passphrases must never be committed
to source control or included in project documentation.

## 7. Personal Development Schema

The following schema was provisioned:

```sql
HEALTHCARE_DEV.DBT_KALYAN
```

Schema owner:

```text
DATA_ENGINEER_DEV_ROLE
```

The schema provides a separate namespace for interactive
dbt development.

It allows development models to be created without using
the shared deployment model names in SILVER and GOLD.

The schema has a one-day data retention period.

Namespace separation does not provide exclusive user-level
security because DATA_ENGINEER_DEV_ROLE is a shared role.

## 8. dbt Cloud Configuration

| Setting | Value |
|---|---|
| Project name | Healthcare Data Engineering |
| Connection | Snowflake |
| Environment | Development |
| Authentication | Key pair |
| Username | KALYAN_DBT_DEV |
| Role | DATA_ENGINEER_DEV_ROLE |
| Warehouse | DEV_WH |
| Database | HEALTHCARE_DEV |
| Schema | DBT_KALYAN |
| Project subdirectory | transformation/dbt |

The encrypted private key and passphrase are configured
through dbt Cloud personal development credentials.

The visible connection settings have been reviewed.

The actual stored private key cannot be inspected through
the masked credential fields.

Native dbt Cloud execution validation remains pending.

## 9. GitHub Integration

Repository:

https://github.com/Kalyangoud21/healthcare-dbt-engineering

Repository visibility: Private

Integration method: Native dbt Cloud GitHub integration

Configured project subdirectory:

```text
transformation/dbt
```

Branching strategy:

| Branch | Purpose |
|---|---|
| main | Production-ready code |
| develop | Integration and development |
| feature/* | Individual development activities |

Current infrastructure feature branch:

```text
feature/snowflake-environment-setup
```

Branch protection, pull request validation, automated CI
and deployment jobs will be configured in later modules.

## 10. Python Connectivity Validation

The existing reusable Snowflake connection module was
used to authenticate the personal development user.

Execution command:

```powershell
python -m scripts.snowflake.test_connection
```

Validated session properties:

| Property | Actual value |
|---|---|
| Current user | KALYAN_DBT_DEV |
| Current role | DATA_ENGINEER_DEV_ROLE |
| Current warehouse | DEV_WH |
| Current database | HEALTHCARE_DEV |
| Current schema | DBT_KALYAN |
| Secondary roles | None |

Result: PASS

The existing connection module supported the new identity
without requiring application code changes.

## 11. Automated Developer RBAC Validation

Validation script:

```text
scripts/snowflake/test_developer_rbac.py
```

Execution command:

```powershell
python -m scripts.snowflake.test_developer_rbac
```

The script validates:

- Expected environment configuration.
- Actual Snowflake session identity.
- Warehouse isolation.
- Database isolation.
- Schema isolation.
- Administrative and service role isolation.
- Personal schema functional permissions.
- Test object cleanup.

### 11.1 Validation Results

Validation date: December 15, 2026

Successful test run ID: EA83D9364C56

| Category | Executed | Passed |
|---|---:|---:|
| Warehouse isolation | 3 | 3 |
| Database isolation | 3 | 3 |
| Schema isolation | 10 | 10 |
| Role isolation | 11 | 11 |
| Functional permissions | 12 | 12 |
| Total | 39 | 39 |

Expected allowed operations: 19

Expected denied operations: 20

Failed tests: 0

Cleanup errors: 0

Overall result: PASS

### 11.2 Functional Permissions

The following operations were validated inside DBT_KALYAN:

- CREATE TABLE
- INSERT
- SELECT
- UPDATE
- DELETE
- ALTER TABLE
- CREATE VIEW
- TRUNCATE TABLE
- DROP VIEW
- DROP TABLE

Scalar assertions verified inserted record counts,
updated values, deleted record counts, view results
and table truncation.

All test data was synthetic.

### 11.3 Authorization Error Handling

Snowflake authorization failures were classified using
SQLSTATE, error number and error message.

Observed error combinations:

| Error number | SQLSTATE | Description |
|---|---|---|
| 2043 | 02000 | Object unavailable or operation cannot be performed |
| 3013 | 42501 | Requested role is not assigned |

The initial developer validation stopped at the QA warehouse
test because the classifier did not recognize one of the
expected Snowflake error message variants.

The classifier was corrected and error logging improved.

The subsequent execution passed all 39 tests.

Error 2043 is ambiguous and may also indicate a missing
resource. Classification relies on prior administrative
confirmation that the tested resources exist.

## 12. Test Object Cleanup

The validation script creates uniquely named test objects.

Successful execution created and removed:

```text
RBAC_TEST_PATIENTS_EA83D9364C56
RBAC_TEST_PATIENTS_VW_EA83D9364C56
```

Independent cleanup verification was performed using
SHOW TABLES and SHOW VIEWS.

Both statements returned zero rows.

Cleanup verification: PASS

## 13. Cumulative Security Validation

| Validation suite | Executed | Passed |
|---|---:|---:|
| dbt DEV functional RBAC | 64 | 64 |
| Cross-environment RSA authentication | 9 | 9 |
| Cross-environment authorization | 63 | 63 |
| Personal developer RBAC | 39 | 39 |
| Total | 175 | 175 |

These totals represent successful executions of the
defined test suites.

Session validation and cleanup checks are excluded.

Some subsequent hardening changes to earlier isolation
scripts have been validated offline but not rerun against
Snowflake.

## 14. Security Controls

Implemented controls include:

- Independent RSA credentials for each dbt identity.
- Encrypted private key storage.
- Restricted local key directory permissions.
- Git exclusion of private keys and credential files.
- Separate personal and automated execution identities.
- Environment-specific deployment roles.
- Disabled secondary roles for tested sessions.
- Session identity validation before functional tests.
- Unique test object names.
- Fully qualified test object references.
- Fail-fast validation.
- Automated cleanup and process exit codes.

## 15. Known Limitations

- The personal development role is shared and does not
  enforce exclusive per-user schema access.
- PUBLIC role privileges are outside the scope of the
  personal developer RBAC test suite.
- The validation does not establish account-wide least
  privilege.
- Shared DEV Bronze, Silver and Gold DML permissions
  were not functionally tested by this suite.
- The test script does not automatically verify the
  existence of every restricted resource.
- The test script does not independently assert the
  Snowflake account identifier before write operations.
- Native dbt Core and dbt Cloud model execution remain
  pending.
- Removal of the service account credential initially
  entered into dbt Cloud has not been independently
  confirmed.
- Automated key rotation has not been implemented.
- QA and PROD object-level functional validation remains
  pending.

## 16. Future Enhancements

- Implement dedicated per-developer roles where required.
- Automate administrative resource preflight validation.
- Consolidate shared authorization error classifiers.
- Add Snowflake account identity assertions.
- Establish RSA key rotation procedures.
- Configure GitHub Actions secrets and environments.
- Configure automated dbt deployment jobs.
- Establish isolated CI development schemas.
- Configure AWS Secrets Manager for Glue credentials.
- Validate Power BI authentication.
- Implement CI/CD and data orchestration.

## 17. Related Project Files

```text
infrastructure/snowflake/
    05_role_privileges.sql
    06_user_service_account_setup.sql
    07_key_pair_authentication_setup.sql
    08_dbt_cloud_development_setup.sql

scripts/snowflake/
    snowflake_connection.py
    test_connection.py
    test_rbac.py
    test_authentication_isolation.py
    test_authorization_isolation.py
    test_developer_rbac.py

docs/
    snowflake_rbac_validation.md
    snowflake_environment_isolation.md
    dbt_cloud_development_setup.md
```

## 18. Implementation Status

Snowflake personal development infrastructure:
Provisioned and validated.

dbt Cloud connection settings:
Configured and reviewed.

GitHub integration:
Configured.

Native dbt project execution:
Pending.

Next milestone:
Initialize the dbt project under transformation/dbt,
configure environment-specific profiles, validate native
dbt connectivity and implement Medallion transformations.
