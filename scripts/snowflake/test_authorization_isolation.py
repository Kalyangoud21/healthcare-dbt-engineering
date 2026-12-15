"""
Validate Snowflake authorization isolation across
DEV, QA and PROD service accounts.

This script performs non-destructive session-level tests.
It does not create, modify or delete Snowflake objects.
"""

import os
from pathlib import Path

from snowflake.connector.errors import Error

from scripts.snowflake.snowflake_connection import (
    get_snowflake_connection,
)


ENVIRONMENTS = ("DEV", "QA", "PROD")

SCHEMAS = ("BRONZE", "SILVER", "GOLD")

ADMIN_ROLES = (
    "ACCOUNTADMIN",
    "SYSADMIN",
    "SECURITYADMIN",
)

EXPECTED_ACCOUNT = os.environ["SNOWFLAKE_ACCOUNT"]

KEY_DIRECTORY = (
    Path(os.environ["LOCALAPPDATA"])
    / "healthcare-dbt-engineering"
    / "keys"
)


def configure_environment(environment):
    """Configure runtime variables for a service account."""

    os.environ["SNOWFLAKE_ACCOUNT"] = EXPECTED_ACCOUNT

    os.environ["SNOWFLAKE_USER"] = (
        f"SVC_DBT_{environment}"
    )

    os.environ["SNOWFLAKE_ROLE"] = (
        f"DBT_{environment}_ROLE"
    )

    os.environ["SNOWFLAKE_WAREHOUSE"] = (
        f"{environment}_WH"
    )

    os.environ["SNOWFLAKE_DATABASE"] = (
        f"HEALTHCARE_{environment}"
    )

    os.environ["SNOWFLAKE_SCHEMA"] = "SILVER"

    os.environ["SNOWFLAKE_PRIVATE_KEY_PATH"] = str(
        KEY_DIRECTORY
        / f"svc_dbt_{environment.lower()}_private_key.p8"
    )

    os.environ.pop(
        "SNOWFLAKE_PRIVATE_KEY_PASSPHRASE",
        None,
    )


def reset_session(cursor, environment):
    """Restore the authorized session context."""

    cursor.execute(
        f"USE ROLE DBT_{environment}_ROLE"
    )

    cursor.execute(
        "USE SECONDARY ROLES NONE"
    )

    cursor.execute(
        f"USE WAREHOUSE {environment}_WH"
    )

    cursor.execute(
        f"USE DATABASE HEALTHCARE_{environment}"
    )

    cursor.execute(
        f"USE SCHEMA HEALTHCARE_{environment}.SILVER"
    )


def validate_session(cursor, environment):
    """Verify that the correct service account is connected."""

    cursor.execute("""
        SELECT
            CURRENT_USER(),
            CURRENT_ROLE(),
            CURRENT_WAREHOUSE(),
            CURRENT_DATABASE(),
            CURRENT_SCHEMA()
    """)

    actual = tuple(cursor.fetchone())

    expected = (
        f"SVC_DBT_{environment}",
        f"DBT_{environment}_ROLE",
        f"{environment}_WH",
        f"HEALTHCARE_{environment}",
        "SILVER",
    )

    if actual != expected:
        raise RuntimeError(
            f"Unexpected session context. "
            f"Expected: {expected}. Actual: {actual}"
        )

    print("Session context validated successfully.")


def build_test_cases(environment):
    """Generate authorization test cases dynamically."""

    tests = []

    # Warehouse access tests
    for target in ENVIRONMENTS:

        tests.append({
            "category": "WAREHOUSE",
            "resource": f"{target}_WH",
            "sql": f"USE WAREHOUSE {target}_WH",
            "expected_allowed": target == environment,
        })

    # Database access tests
    for target in ENVIRONMENTS:

        tests.append({
            "category": "DATABASE",
            "resource": f"HEALTHCARE_{target}",
            "sql": f"USE DATABASE HEALTHCARE_{target}",
            "expected_allowed": target == environment,
        })

    # Schema access tests
    for target in ENVIRONMENTS:

        for schema in SCHEMAS:

            resource = f"HEALTHCARE_{target}.{schema}"

            tests.append({
                "category": "SCHEMA",
                "resource": resource,
                "sql": f"USE SCHEMA {resource}",
                "expected_allowed": target == environment,
            })

    # Environment role switching tests
    for target in ENVIRONMENTS:

        role = f"DBT_{target}_ROLE"

        tests.append({
            "category": "ROLE",
            "resource": role,
            "sql": f"USE ROLE {role}",
            "expected_allowed": target == environment,
        })

    # Administrative role access tests
    for role in ADMIN_ROLES:

        tests.append({
            "category": "ADMIN_ROLE",
            "resource": role,
            "sql": f"USE ROLE {role}",
            "expected_allowed": False,
        })

    return tests


def is_authorization_error(error):
    """Identify expected Snowflake authorization errors."""

    message = str(error).lower()

    # Explicit insufficient privilege error.
    if error.sqlstate == "42501":
        return True

    # Snowflake may conceal unauthorized resources
    # behind object-not-found responses.
    #
    # Administrative preflight has confirmed that
    # all target resources exist.
    if (
        error.errno == 2043
        and error.sqlstate == "02000"
        and (
            "not authorized" in message
            or "operation cannot be performed" in message
        )
    ):
        return True

    return False


def execute_test(cursor, environment, test, test_id):
    """Execute and evaluate one authorization test."""

    # Restore the session before every test.
    # Reset failures must not count as expected denials.
    reset_session(cursor, environment)

    expected_allowed = test["expected_allowed"]

    print("-" * 70)

    print(f"Test ID     : {test_id}")
    print(f"Environment : {environment}")
    print(f"Category    : {test['category']}")
    print(f"Resource    : {test['resource']}")
    print(f"SQL         : {test['sql']}")

    print(
        "Expected    :",
        "ALLOW" if expected_allowed else "DENY",
    )

    try:

        cursor.execute(test["sql"])

        passed = expected_allowed

        print("Actual      : ALLOW")

    except Error as error:

        authorization_denied = is_authorization_error(error)

        passed = (
            not expected_allowed
            and authorization_denied
        )

        print(f"Error code  : {error.errno}")
        print(f"SQL state   : {error.sqlstate}")
        print(f"Error       : {error}")

        if authorization_denied:
            print("Actual      : DENY")
        else:
            print("Actual      : UNEXPECTED ERROR")

    print(
        "Result      :",
        "PASS" if passed else "FAIL",
    )

    return {
        "test_id": test_id,
        "environment": environment,
        "category": test["category"],
        "resource": test["resource"],
        "expected_allowed": expected_allowed,
        "passed": passed,
    }


def run_environment_tests(environment):
    """Execute authorization tests for one environment."""

    print("=" * 70)
    print(f"{environment} AUTHORIZATION ISOLATION TESTS")
    print("=" * 70)

    configure_environment(environment)

    connection = None

    results = []

    try:

        connection = get_snowflake_connection()

        with connection.cursor() as cursor:

            reset_session(cursor, environment)

            validate_session(cursor, environment)

            tests = build_test_cases(environment)

            for index, test in enumerate(tests, start=1):

                test_id = f"{environment}-{index:03d}"

                result = execute_test(
                    cursor,
                    environment,
                    test,
                    test_id,
                )

                results.append(result)

                if not result["passed"]:

                    raise RuntimeError(
                        f"Authorization test {test_id} failed. "
                        "Stopping further tests."
                    )

    finally:

        if connection is not None:

            connection.close()

            print(
                f"{environment} Snowflake connection closed."
            )

    return results


def print_summary(results):
    """Print consolidated authorization test results."""

    print("=" * 70)
    print("AUTHORIZATION ISOLATION TEST SUMMARY")
    print("=" * 70)

    for environment in ENVIRONMENTS:

        environment_results = [
            result
            for result in results
            if result["environment"] == environment
        ]

        passed = sum(
            result["passed"]
            for result in environment_results
        )

        print(
            f"{environment:5} : "
            f"{passed}/{len(environment_results)} passed"
        )

    total = len(results)

    passed = sum(
        result["passed"]
        for result in results
    )

    failed = total - passed

    allowed = sum(
        result["expected_allowed"]
        and result["passed"]
        for result in results
    )

    denied = sum(
        not result["expected_allowed"]
        and result["passed"]
        for result in results
    )

    print("-" * 70)

    print(f"Total tests          : {total}")
    print(f"Passed tests         : {passed}")
    print(f"Failed tests         : {failed}")
    print(f"Verified allowed     : {allowed}")
    print(f"Verified denied      : {denied}")

    print("=" * 70)

    if (
        total != 63
        or failed != 0
        or allowed != 18
        or denied != 45
    ):
        raise SystemExit(1)


def main():

    print("=" * 70)
    print("SNOWFLAKE AUTHORIZATION ISOLATION TEST")
    print("=" * 70)

    results = []

    for environment in ENVIRONMENTS:

        environment_results = run_environment_tests(
            environment
        )

        results.extend(environment_results)

    print_summary(results)


if __name__ == "__main__":
    main()
