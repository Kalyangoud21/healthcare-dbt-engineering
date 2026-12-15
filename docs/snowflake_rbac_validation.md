
# Snowflake Authentication and RBAC Validation

## 1. Overview

This module validates secure Snowflake connectivity,
role-based access control, environment isolation,
and cross-schema transformations for the Healthcare
Data Engineering project.

All validation uses synthetic healthcare data.

## 2. Authentication Configuration

- Authentication method: RSA key-pair authentication
- RSA key size: 2048 bits
- Private key encryption: AES-256-CBC
- Service account: SVC_DBT_DEV
- Execution role: DBT_DEV_ROLE
- Warehouse: DEV_WH
- Database: HEALTHCARE_DEV
- Default schema: SILVER
- Secondary roles: Disabled during validation

Private keys are stored outside the Git repository.
Passphrases are supplied securely at runtime.
No credentials are committed to source control.

## 3. Security Architecture

### Bronze

- Read-only access for DBT_DEV_ROLE
- SELECT permitted on tables and views
- Source data modification prohibited
- Permanent table and view creation prohibited
- Source object ownership retained by SYSADMIN

### Silver

- Table and view creation permitted
- DDL and DML permitted on dbt-owned objects
- Incremental MERGE operations supported
- Schema evolution supported on owned objects

### Gold

- Table and view creation permitted
- DDL and DML permitted on dbt-owned objects
- Aggregation and reporting transformations supported

### Environment Isolation

The DEV service account cannot access QA or PROD
warehouses, databases, or schemas.

Administrative and PROD role activation is prohibited.

## 4. Validation Results

| Test Category | Total | Passed | Failed |
|---|---:|---:|---:|
| Warehouse isolation | 3 | 3 | 0 |
| Database isolation | 3 | 3 | 0 |
| Role isolation | 2 | 2 | 0 |
| Schema-level permissions | 9 | 9 | 0 |
| Bronze read-only permissions | 10 | 10 | 0 |
| Silver DDL and DML | 12 | 12 | 0 |
| Gold DDL and DML | 12 | 12 | 0 |
| Cross-schema transformations | 13 | 13 | 0 |
| Total | 64 | 64 | 0 |

Success rate: 100%

Validation date: 2026-12-15

## 5. Data Quality and Reconciliation

| Validation | Expected | Actual |
|---|---:|---:|
| Bronze record count | 5 | 5 |
| Silver record count | 5 | 5 |
| Distinct patient IDs | 5 | 5 |
| Null patient IDs | 0 | 0 |
| Gold aggregated records | 4 | 4 |
| Gold total patient count | 5 | 5 |
| Bronze-Silver difference | 0 | 0 |
| Silver-Gold difference | 0 | 0 |
| Florida patient count | 2 | 2 |

All nine automated data assertions passed.

## 6. Test Framework Components

### Connection Utility

scripts/snowflake/snowflake_connection.py

Provides reusable Snowflake connectivity using
RSA key-pair authentication and runtime environment
variables.

### Connection Validation

scripts/snowflake/test_connection.py

Validates authentication and active session context.

### RBAC Validation

scripts/snowflake/test_rbac.py

Provides:

- Positive permission testing
- Negative permission testing
- Environment isolation testing
- Snowflake error classification
- Reusable Gold test generation
- Automated scalar data assertions
- Fail-fast execution
- Test execution summary

### Test Data Setup

tests/snowflake/01_rbac_test_data_setup.sql

Creates synthetic Bronze source tables and views.

### Test Data Cleanup

tests/snowflake/02_rbac_test_data_cleanup.sql

Removes synthetic Bronze objects and verifies
the absence of remaining test objects.

## 7. Runtime Environment Variables

Required environment variables:

- SNOWFLAKE_ACCOUNT
- SNOWFLAKE_USER
- SNOWFLAKE_ROLE
- SNOWFLAKE_WAREHOUSE
- SNOWFLAKE_DATABASE
- SNOWFLAKE_SCHEMA
- SNOWFLAKE_PRIVATE_KEY_PATH

Optional runtime variable:

- SNOWFLAKE_PRIVATE_KEY_PASSPHRASE

For local execution, the connection utility prompts
for the passphrase if it is not supplied.

## 8. Execution Procedure

1. Activate the Python virtual environment.
2. Configure the required environment variables.
3. Verify that the test object names are available.
4. Execute the test data setup SQL as SYSADMIN.
5. Execute the connection validation:

   python -m scripts.snowflake.test_connection

6. Execute the RBAC validation:

   python -m scripts.snowflake.test_rbac

7. Review the test results.
8. Execute the cleanup SQL as SYSADMIN.
9. Verify that all test objects have been removed.

The setup script must be executed before rerunning
the complete RBAC suite.

If execution fails midway, inspect remaining test
objects before attempting another run.

## 9. Security Considerations

- Apply the principle of least privilege.
- Use separate service identities for each environment.
- Do not store private keys in Git.
- Do not hardcode passwords or passphrases.
- Disable secondary roles during RBAC testing.
- Use synthetic data for destructive permission tests.
- Stop execution immediately on unexpected results.
- Verify resource existence before interpreting
  ambiguous authorization errors.

## 10. Current Limitations

- Functional validation covers the DEV service account.
- QA and PROD service authentication remains pending.
- Resource existence prechecks are currently manual.
- Some negative tests attempt destructive operations
  against disposable synthetic objects.
- DDL and DML tests validate operation success.
- Cross-schema tests validate selected scalar results,
  not every transformed column value.
- Actual dbt model execution remains pending.
- Automated CI/CD execution remains pending.
- AWS Glue and Power BI connectivity remain pending.

## 11. Final Status

DEV Snowflake authentication, RBAC permissions,
Medallion transformations, data reconciliation,
and test object cleanup have been validated.

Status: COMPLETED
