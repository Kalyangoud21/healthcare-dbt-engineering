# Snowflake Environment Isolation and Security Validation

## 1. Overview

This document describes the environment isolation, RSA key-pair authentication and automated security validation implemented for the Healthcare Data Engineering project.

The project uses synthetic healthcare data and maintains separate Development (DEV), Quality Assurance (QA) and Production (PROD) environments within a Snowflake account.

**Validation date:** December 15, 2026

## 2. Security Objectives

- Establish independent environment-specific service identities.
- Implement secure RSA key-pair authentication.
- Enforce role-based access control and least-privilege principles.
- Prevent unauthorized cross-environment access.
- Prevent unauthorized administrative role activation.
- Automate positive and negative security testing.
- Protect credentials from source control exposure.

## 3. Environment Architecture

| Component | DEV | QA | PROD |
|---|---|---|---|
| Service account | SVC_DBT_DEV | SVC_DBT_QA | SVC_DBT_PROD |
| Role | DBT_DEV_ROLE | DBT_QA_ROLE | DBT_PROD_ROLE |
| Warehouse | DEV_WH | QA_WH | PROD_WH |
| Database | HEALTHCARE_DEV | HEALTHCARE_QA | HEALTHCARE_PROD |
| Default schema | SILVER | SILVER | SILVER |
| Authentication | RSA key pair | RSA key pair | RSA key pair |

Each database contains three Medallion architecture schemas:

- BRONZE: Raw source data.
- SILVER: Cleansed, standardized and validated data.
- GOLD: Business-ready analytical data.

## 4. Authentication Architecture

Each dbt service account has an independent RSA key pair.

### 4.1 Key Management Standards

- RSA key size: 2048 bits.
- Private key format: Encrypted PKCS#8.
- Private key encryption: AES-256-CBC.
- Authentication mechanism: Snowflake JWT.
- Public key registration: Environment-specific Snowflake service user.
- Private key storage: Restricted local directory outside the Git repository.
- Passphrase handling: Interactive masked input during local execution.

Private keys and passphrases must never be committed to source control.

### 4.2 Public Key Validation

Public key fingerprints were calculated locally using SHA-256 and compared with the corresponding Snowflake user properties.

| Environment | Key generation | Registration | Fingerprint validation | Python connectivity |
|---|---|---|---|---|
| DEV | Passed | Passed | Matched | Passed |
| QA | Passed | Passed | Matched | Passed |
| PROD | Passed | Passed | Matched | Passed |

All three RSA public key fingerprints were verified to be distinct.

## 5. Role-Based Access Control

Each dbt service account is assigned its corresponding environment-specific role.

### 5.1 Intended Schema Permissions

| Schema | Intended permissions |
|---|---|
| BRONZE | Read-only access to source tables and views |
| SILVER | Create tables and views; manage dbt-owned transformation objects |
| GOLD | Create tables and views; manage dbt-owned analytical objects |

Object ownership determines additional permissions available to the creating role.

The dbt roles do not receive unrestricted administrative privileges.

### 5.2 Environment Access Matrix

| Service account | DEV | QA | PROD |
|---|---|---|---|
| SVC_DBT_DEV | Allowed | Denied | Denied |
| SVC_DBT_QA | Denied | Allowed | Denied |
| SVC_DBT_PROD | Denied | Denied | Allowed |

This matrix represents the tested healthcare warehouses, databases, Medallion schemas and environment-specific dbt roles.

### 5.3 Administrative Role Restrictions

All three dbt service accounts were tested against the following administrative roles:

- ACCOUNTADMIN
- SYSADMIN
- SECURITYADMIN

All nine unauthorized administrative role activation attempts were rejected.

## 6. Administrative Preflight Validation

Before executing automated isolation tests, administrative inspection confirmed:

- Three environment-specific service accounts.
- One directly assigned environment-specific role per dbt service account.
- Three project warehouses.
- Three healthcare databases.
- Nine Medallion schemas.
- Twenty-seven direct project privilege grants across the dbt roles.
- Six future grants across the dbt roles.
- No healthcare project resource grants identified through the inspected PUBLIC and SNOWFLAKE_LEARNING_ROLE grants.

The administrative preflight establishes that the resources targeted by negative authorization tests exist.

## 7. Automated Security Testing Framework

### 7.1 Framework Components

| File | Responsibility |
|---|---|
| scripts/snowflake/snowflake_connection.py | Reusable RSA-authenticated Snowflake connectivity |
| scripts/snowflake/test_connection.py | Session connectivity and context validation |
| scripts/snowflake/test_rbac.py | DEV functional RBAC testing |
| scripts/snowflake/test_authentication_isolation.py | Cross-environment authentication testing |
| scripts/snowflake/test_authorization_isolation.py | Cross-environment authorization testing |

### 7.2 Authentication Isolation Testing

Each environment-specific private key was tested against all three dbt service accounts.

| Private key | SVC_DBT_DEV | SVC_DBT_QA | SVC_DBT_PROD |
|---|---|---|---|
| DEV | Allowed | Denied | Denied |
| QA | Denied | Allowed | Denied |
| PROD | Denied | Denied | Allowed |

Authentication test results:

- Total tests: 9
- Successful authorized combinations: 3
- Rejected unauthorized combinations: 6
- Passed tests: 9
- Failed tests: 0

### 7.3 Authorization Isolation Testing

The authorization framework dynamically generates 21 tests for each environment.

The framework establishes an independent connection, validates the session context, disables secondary roles and resets the authorized session context before each test.

| Test category | Allowed | Denied | Total |
|---|---:|---:|---:|
| Warehouse access | 3 | 6 | 9 |
| Database access | 3 | 6 | 9 |
| Medallion schema access | 9 | 18 | 27 |
| Environment role activation | 3 | 6 | 9 |
| Administrative role activation | 0 | 9 | 9 |
| Total | 18 | 45 | 63 |

### 7.4 Authorization Results by Environment

| Environment | Passed | Failed |
|---|---:|---:|
| DEV | 21 | 0 |
| QA | 21 | 0 |
| PROD | 21 | 0 |
| Total | 63 | 0 |

Authorization isolation tests perform session-level operations without creating, modifying or deleting database objects.

## 8. Snowflake Security Error Handling

| Error code | SQL state | Observed behavior |
|---|---|---|
| 390144 | 28000 | Invalid JWT authentication |
| 2043 | 02000 | Object unavailable or operation cannot be performed |
| 3013 | 42501 | Requested role not assigned to executing user |
| 3001 | 42501 | Access control or insufficient privilege error |

Error 2043 is ambiguous because Snowflake can conceal unauthorized resources behind object availability errors.

The test framework uses administrative resource verification and recognized error responses to classify expected denials.

Unexpected errors must not be treated as successful security tests.

## 9. Consolidated Security Validation Results

| Test suite | Executed | Passed | Failed |
|---|---:|---:|---:|
| DEV functional RBAC | 64 | 64 | 0 |
| Authentication isolation | 9 | 9 | 0 |
| Authorization isolation | 63 | 63 | 0 |
| Total | 136 | 136 | 0 |

The DEV functional RBAC suite also included nine scalar data assertions. Ten cleanup checks confirmed the removal of temporary test objects.

## 10. Test Execution Procedures

Execute the authentication isolation tests from the project root:

```powershell
python -m scripts.snowflake.test_authentication_isolation
```

Execute the authorization isolation tests:

```powershell
python -m scripts.snowflake.test_authorization_isolation
```

Enter the environment-specific private key passphrase when prompted.

Validate the process exit code:

```powershell
$LASTEXITCODE
```

Expected successful exit code: 0.

Administrative resource verification should be repeated when the infrastructure or role configuration changes.

The DEV functional RBAC suite requires its synthetic test fixtures and must not be executed against QA or PROD.

## 11. Security Considerations and Known Limitations

- The tests establish project-level environment isolation rather than complete account-wide security compliance.
- QA and PROD object-level DDL and DML permissions have not been functionally tested.
- PUBLIC retains certain Snowflake system privileges and access to learning resources through SNOWFLAKE_LEARNING_ROLE.
- Disabling secondary roles does not remove privileges inherited through PUBLIC.
- Account-wide PUBLIC privilege hardening remains pending.
- The authentication error classifier was tightened after   the successful nine-test execution. The revised classifier  passed syntax validation and seven offline expression tests.  Live Snowflake revalidation of the revised classifier
  remains pending.
- The authorization error classifier relies on administrative preflight verification for ambiguous resource availability errors.
- The isolation scripts stop execution when unexpected test results occur.
- Native dbt authentication and model execution remain pending.
- GitHub Actions secret management and CI/CD integration remain pending.
- AWS Glue and Power BI authentication remain pending.
- Automated key rotation and credential lifecycle management remain pending.

## 12. Future Enhancements

- Configure native dbt environment profiles.
- Integrate GitHub Actions environment-specific secrets.
- Establish isolated CI execution schemas.
- Implement automated dbt build and test validation.
- Integrate AWS Secrets Manager for ingestion credentials.
- Implement RSA key rotation procedures.
- Introduce automated security regression testing.
- Establish operational monitoring and audit reporting.

## 13. Conclusion

Independent RSA authentication and project-level authorization isolation have been successfully validated for DEV, QA and PROD dbt service accounts.

All 136 planned functional security tests passed during the recorded validation runs.

The implemented infrastructure provides a validated foundation for subsequent dbt transformation development, CI/CD integration and data orchestration.
