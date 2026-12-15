
"""
Validate Snowflake personal developer RBAC.

Expected identity:
    User: KALYAN_DBT_DEV
    Role: DATA_ENGINEER_DEV_ROLE
    Warehouse: DEV_WH
    Database: HEALTHCARE_DEV
    Schema: DBT_KALYAN

All write operations are restricted to uniquely named
test objects inside HEALTHCARE_DEV.DBT_KALYAN.
"""

import os
import sys
from uuid import uuid4

from snowflake.connector.errors import Error

from scripts.snowflake.snowflake_connection import (
    get_snowflake_connection,
)


EXPECTED_USER = "KALYAN_DBT_DEV"
EXPECTED_ROLE = "DATA_ENGINEER_DEV_ROLE"
EXPECTED_WAREHOUSE = "DEV_WH"
EXPECTED_DATABASE = "HEALTHCARE_DEV"
EXPECTED_SCHEMA = "DBT_KALYAN"

TEST_RUN_ID = uuid4().hex[:12].upper()

TEST_TABLE = (
    f"HEALTHCARE_DEV.DBT_KALYAN."
    f"RBAC_TEST_PATIENTS_{TEST_RUN_ID}"
)

TEST_VIEW = (
    f"HEALTHCARE_DEV.DBT_KALYAN."
    f"RBAC_TEST_PATIENTS_VW_{TEST_RUN_ID}"
)


class DeveloperRBACValidator:

    def __init__(self, connection):
        self.connection = connection
        self.cursor = connection.cursor()

        self.results = []
        self.cleanup_errors = []

        self.table_created = False
        self.view_created = False

    def execute(self, sql):
        return self.cursor.execute(sql)

    def reset_context(self):
        self.execute(f"USE ROLE {EXPECTED_ROLE}")
        self.execute("USE SECONDARY ROLES NONE")
        self.execute(f"USE WAREHOUSE {EXPECTED_WAREHOUSE}")
        self.execute(f"USE DATABASE {EXPECTED_DATABASE}")
        self.execute(f"USE SCHEMA {EXPECTED_SCHEMA}")

    def validate_session(self):

        self.execute("USE SECONDARY ROLES NONE")

        actual = self.execute("""
            SELECT
                CURRENT_USER(),
                CURRENT_ROLE(),
                CURRENT_WAREHOUSE(),
                CURRENT_DATABASE(),
                CURRENT_SCHEMA()
        """).fetchone()

        expected = (
            EXPECTED_USER,
            EXPECTED_ROLE,
            EXPECTED_WAREHOUSE,
            EXPECTED_DATABASE,
            EXPECTED_SCHEMA,
        )

        if actual != expected:
            raise RuntimeError(
                "Unexpected Snowflake session. "
                f"Expected: {expected}; Actual: {actual}"
            )

        print("\nSESSION VALIDATION")
        print("-" * 65)

        for name, value in zip(
            ["User", "Role", "Warehouse", "Database", "Schema"],
            actual,
        ):
            print(f"{name:<15}: {value}")

        print("Session validation: PASS")

    @staticmethod
    def is_authorization_error(error):

        sqlstate = getattr(error, "sqlstate", None)
        errno = getattr(error, "errno", None)
        message = str(error).lower()

        if sqlstate == "42501":
            return True

        if errno == 2043 and sqlstate == "02000":
            return (
                "not authorized" in message
                or "operation cannot be performed" in message
            )

        return False

    def record_result(
        self,
        test_id,
        description,
        expected,
        passed,
        details="",
    ):

        self.results.append({
            "test_id": test_id,
            "description": description,
            "expected": expected,
            "passed": passed,
            "details": details,
        })

        status = "PASS" if passed else "FAIL"

        print(f"[{status}] {test_id} - {description}")

        if details:
            print(f"       {details}")

    def run_access_test(
        self,
        test_id,
        description,
        sql,
        expected_allowed,
    ):

        self.reset_context()

        expected = "ALLOWED" if expected_allowed else "DENIED"

        try:
            self.execute(sql)

        except Error as error:

            authorization_error = self.is_authorization_error(error)

            passed = (
                not expected_allowed
                and authorization_error
            )

            self.record_result(
                test_id,
                description,
                expected,
                passed,
                f"errno={error.errno}, "
                f"sqlstate={error.sqlstate}, "
                f"message={error.msg}",
            )

        else:
            self.record_result(
                test_id,
                description,
                expected,
                expected_allowed,
            )

        finally:
            self.reset_context()

        if not self.results[-1]["passed"]:
            raise RuntimeError(
                f"Validation failed: {test_id}"
            )

    def run_functional_test(
        self,
        test_id,
        description,
        sql,
        expected_scalar=None,
        created_object=None,
    ):

        self.reset_context()

        try:
            result = self.execute(sql)

            if created_object == "TABLE":
                self.table_created = True

            elif created_object == "VIEW":
                self.view_created = True

            if expected_scalar is not None:

                actual_scalar = result.fetchone()[0]

                passed = actual_scalar == expected_scalar

                details = (
                    f"Expected={expected_scalar}, "
                    f"Actual={actual_scalar}"
                )

            else:
                passed = True
                details = ""

            self.record_result(
                test_id,
                description,
                "ALLOWED",
                passed,
                details,
            )

        except Error as error:

            self.record_result(
                test_id,
                description,
                "ALLOWED",
                False,
                str(error),
            )

        if not self.results[-1]["passed"]:
            raise RuntimeError(
                f"Functional validation failed: {test_id}"
            )

    def validate_warehouses(self):

        print("\nWAREHOUSE ISOLATION")
        print("-" * 65)

        tests = [
            ("DEV-001", "DEV_WH", True),
            ("DEV-002", "QA_WH", False),
            ("DEV-003", "PROD_WH", False),
        ]

        for test_id, warehouse, allowed in tests:

            self.run_access_test(
                test_id,
                f"Access warehouse {warehouse}",
                f"USE WAREHOUSE {warehouse}",
                allowed,
            )

    def validate_databases(self):

        print("\nDATABASE ISOLATION")
        print("-" * 65)

        tests = [
            ("DEV-004", "HEALTHCARE_DEV", True),
            ("DEV-005", "HEALTHCARE_QA", False),
            ("DEV-006", "HEALTHCARE_PROD", False),
        ]

        for test_id, database, allowed in tests:

            self.run_access_test(
                test_id,
                f"Access database {database}",
                f"USE DATABASE {database}",
                allowed,
            )

    def validate_schemas(self):

        print("\nSCHEMA ISOLATION")
        print("-" * 65)

        tests = [
            ("DEV-007", "HEALTHCARE_DEV.BRONZE", True),
            ("DEV-008", "HEALTHCARE_DEV.SILVER", True),
            ("DEV-009", "HEALTHCARE_DEV.GOLD", True),
            ("DEV-010", "HEALTHCARE_DEV.DBT_KALYAN", True),

            ("DEV-011", "HEALTHCARE_QA.BRONZE", False),
            ("DEV-012", "HEALTHCARE_QA.SILVER", False),
            ("DEV-013", "HEALTHCARE_QA.GOLD", False),

            ("DEV-014", "HEALTHCARE_PROD.BRONZE", False),
            ("DEV-015", "HEALTHCARE_PROD.SILVER", False),
            ("DEV-016", "HEALTHCARE_PROD.GOLD", False),
        ]

        for test_id, schema, allowed in tests:

            self.run_access_test(
                test_id,
                f"Access schema {schema}",
                f"USE SCHEMA {schema}",
                allowed,
            )

    def validate_roles(self):

        print("\nROLE ISOLATION")
        print("-" * 65)

        tests = [
            ("DEV-017", "DATA_ENGINEER_DEV_ROLE", True),
            ("DEV-018", "ACCOUNTADMIN", False),
            ("DEV-019", "SECURITYADMIN", False),
            ("DEV-020", "SYSADMIN", False),
            ("DEV-021", "HEALTHCARE_ADMIN_ROLE", False),
            ("DEV-022", "DBT_DEV_ROLE", False),
            ("DEV-023", "DBT_QA_ROLE", False),
            ("DEV-024", "DBT_PROD_ROLE", False),
            ("DEV-025", "GLUE_DEV_ROLE", False),
            ("DEV-026", "GLUE_PROD_ROLE", False),
            ("DEV-027", "BI_READONLY_ROLE", False),
        ]

        for test_id, role, allowed in tests:

            self.run_access_test(
                test_id,
                f"Activate role {role}",
                f"USE ROLE {role}",
                allowed,
            )

    def validate_functional_permissions(self):

        print("\nPERSONAL SCHEMA FUNCTIONAL VALIDATION")
        print("-" * 65)

        self.run_functional_test(
            "DEV-028",
            "Create test table",
            f"""
            CREATE TABLE {TEST_TABLE} (
                PATIENT_ID NUMBER,
                PATIENT_NAME VARCHAR(100),
                STATE VARCHAR(2)
            )
            """,
            created_object="TABLE",
        )

        self.run_functional_test(
            "DEV-029",
            "Insert synthetic patient records",
            f"""
            INSERT INTO {TEST_TABLE}
            VALUES
                (1001, 'Patient Test A', 'FL'),
                (1002, 'Patient Test B', 'TX'),
                (1003, 'Patient Test C', 'CA')
            """,
        )

        self.run_functional_test(
            "DEV-030",
            "Validate inserted record count",
            f"SELECT COUNT(*) FROM {TEST_TABLE}",
            expected_scalar=3,
        )

        self.run_functional_test(
            "DEV-031",
            "Update test record",
            f"""
            UPDATE {TEST_TABLE}
            SET STATE = 'NY'
            WHERE PATIENT_ID = 1001
            """,
        )

        self.run_functional_test(
            "DEV-032",
            "Validate updated record",
            f"""
            SELECT STATE
            FROM {TEST_TABLE}
            WHERE PATIENT_ID = 1001
            """,
            expected_scalar="NY",
        )

        self.run_functional_test(
            "DEV-033",
            "Delete test record",
            f"""
            DELETE FROM {TEST_TABLE}
            WHERE PATIENT_ID = 1003
            """,
        )

        self.run_functional_test(
            "DEV-034",
            "Validate record count after deletion",
            f"SELECT COUNT(*) FROM {TEST_TABLE}",
            expected_scalar=2,
        )

        self.run_functional_test(
            "DEV-035",
            "Alter test table",
            f"""
            ALTER TABLE {TEST_TABLE}
            ADD COLUMN IS_ACTIVE BOOLEAN DEFAULT TRUE
            """,
        )

        self.run_functional_test(
            "DEV-036",
            "Create test view",
            f"""
            CREATE VIEW {TEST_VIEW} AS
            SELECT
                PATIENT_ID,
                PATIENT_NAME,
                STATE,
                IS_ACTIVE
            FROM {TEST_TABLE}
            WHERE IS_ACTIVE = TRUE
            """,
            created_object="VIEW",
        )

        self.run_functional_test(
            "DEV-037",
            "Validate test view record count",
            f"SELECT COUNT(*) FROM {TEST_VIEW}",
            expected_scalar=2,
        )

        self.run_functional_test(
            "DEV-038",
            "Truncate test table",
            f"TRUNCATE TABLE {TEST_TABLE}",
        )

        self.run_functional_test(
            "DEV-039",
            "Validate empty test table",
            f"SELECT COUNT(*) FROM {TEST_TABLE}",
            expected_scalar=0,
        )

    def cleanup(self):

        print("\nTEST OBJECT CLEANUP")
        print("-" * 65)

        if not self.table_created and not self.view_created:
            print("No test objects require cleanup.")
            return

        try:
            self.reset_context()

        except Exception as error:
            self.cleanup_errors.append(str(error))
            return

        objects = [
            ("VIEW", TEST_VIEW, self.view_created),
            ("TABLE", TEST_TABLE, self.table_created),
        ]

        for object_type, object_name, created in objects:

            if not created:
                continue

            try:
                self.execute(
                    f"DROP {object_type} IF EXISTS {object_name}"
                )

                print(f"[PASS] Removed {object_name}")

            except Exception as error:

                self.cleanup_errors.append(
                    f"{object_name}: {error}"
                )

                print(f"[FAIL] Cleanup failed: {object_name}")

    def print_summary(self):

        total = len(self.results)

        passed = sum(
            result["passed"]
            for result in self.results
        )

        failed = total - passed

        print("\n" + "=" * 65)
        print("DEVELOPER RBAC VALIDATION SUMMARY")
        print("=" * 65)

        print(f"Test run ID      : {TEST_RUN_ID}")
        print(f"Tests executed   : {total}")
        print(f"Tests passed     : {passed}")
        print(f"Tests failed     : {failed}")
        print(f"Cleanup errors   : {len(self.cleanup_errors)}")

        success = (
            total == 39
            and failed == 0
            and not self.cleanup_errors
        )

        print(
            "Overall result   : "
            + ("PASS" if success else "FAIL")
        )

        print("=" * 65)

        return success


def main():

    print("=" * 65)
    print("SNOWFLAKE PERSONAL DEVELOPER RBAC VALIDATION")
    print("=" * 65)

    connection = None
    validator = None
    success = False
    execution_error = None

    try:

        expected_environment = {
            "SNOWFLAKE_USER": EXPECTED_USER,
            "SNOWFLAKE_ROLE": EXPECTED_ROLE,
            "SNOWFLAKE_WAREHOUSE": EXPECTED_WAREHOUSE,
            "SNOWFLAKE_DATABASE": EXPECTED_DATABASE,
            "SNOWFLAKE_SCHEMA": EXPECTED_SCHEMA,
        }

        for variable, expected in expected_environment.items():

            actual = os.environ.get(variable)

            if actual != expected:
                raise RuntimeError(
                    f"Invalid {variable}. "
                    f"Expected={expected}, Actual={actual}"
                )

        connection = get_snowflake_connection()

        validator = DeveloperRBACValidator(connection)

        validator.validate_session()

        validator.validate_warehouses()
        validator.validate_databases()
        validator.validate_schemas()
        validator.validate_roles()
        validator.validate_functional_permissions()

    except Exception as error:

        execution_error = error

        print(f"\nVALIDATION ERROR: {error}")

    finally:

        if validator is not None:

            validator.cleanup()

            success = validator.print_summary()

            validator.cursor.close()

        if connection is not None:

            connection.close()

            print("Snowflake connection closed.")

    return 0 if success and execution_error is None else 1


if __name__ == "__main__":
    sys.exit(main())
