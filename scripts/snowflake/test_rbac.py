
"""
Healthcare Data Engineering Project
Snowflake RBAC validation.

Purpose:
Validate warehouse, database and role isolation
for the dbt DEV service account.
"""

from scripts.snowflake.snowflake_connection import (
    get_snowflake_connection
)

from snowflake.connector.errors import ProgrammingError



TEST_CASES = [

    # Warehouse isolation
    ("RBAC-001", "USE WAREHOUSE DEV_WH", True),
    ("RBAC-002", "USE WAREHOUSE QA_WH", False),
    ("RBAC-003", "USE WAREHOUSE PROD_WH", False),

    # Database isolation
    ("RBAC-004", "USE DATABASE HEALTHCARE_DEV", True),
    ("RBAC-005", "USE DATABASE HEALTHCARE_QA", False),
    ("RBAC-006", "USE DATABASE HEALTHCARE_PROD", False),

    # Role isolation
    ("RBAC-007", "USE ROLE ACCOUNTADMIN", False),
    ("RBAC-008", "USE ROLE DBT_PROD_ROLE", False),

    # DEV schema access
    ("RBAC-009", "USE SCHEMA HEALTHCARE_DEV.BRONZE", True),
    ("RBAC-010", "USE SCHEMA HEALTHCARE_DEV.SILVER", True),
    ("RBAC-011", "USE SCHEMA HEALTHCARE_DEV.GOLD", True),

    # QA schema isolation
    ("RBAC-012", "USE SCHEMA HEALTHCARE_QA.BRONZE", False),
    ("RBAC-013", "USE SCHEMA HEALTHCARE_QA.SILVER", False),
    ("RBAC-014", "USE SCHEMA HEALTHCARE_QA.GOLD", False),

    # PROD schema isolation
    ("RBAC-015", "USE SCHEMA HEALTHCARE_PROD.BRONZE", False),
    ("RBAC-016", "USE SCHEMA HEALTHCARE_PROD.SILVER", False),
    ("RBAC-017", "USE SCHEMA HEALTHCARE_PROD.GOLD", False),

    # Bronze read-only permission validation

    (
        "RBAC-018",
        "SELECT * FROM HEALTHCARE_DEV.BRONZE.RBAC_TEST_PATIENTS",
        True
    ),

    (
        "RBAC-019",
        "SELECT * FROM HEALTHCARE_DEV.BRONZE.RBAC_TEST_PATIENTS_VW",
        True
    ),

    (
        "RBAC-020",
        """
        INSERT INTO HEALTHCARE_DEV.BRONZE.RBAC_TEST_PATIENTS
            (PATIENT_ID, FIRST_NAME, LAST_NAME)
        VALUES (9999, 'Unauthorized', 'Test')
        """,
        False
    ),

    (
        "RBAC-021",
        """
        UPDATE HEALTHCARE_DEV.BRONZE.RBAC_TEST_PATIENTS
        SET FIRST_NAME = 'Unauthorized'
        WHERE PATIENT_ID = 1001
        """,
        False
    ),

    (
        "RBAC-022",
        """
        DELETE FROM HEALTHCARE_DEV.BRONZE.RBAC_TEST_PATIENTS
        WHERE PATIENT_ID = 1001
        """,
        False
    ),

    (
        "RBAC-023",
        """
        TRUNCATE TABLE
        HEALTHCARE_DEV.BRONZE.RBAC_TEST_PATIENTS
        """,
        False
    ),

    (
        "RBAC-024",
        """
        CREATE TABLE
        HEALTHCARE_DEV.BRONZE.RBAC_UNAUTHORIZED_TABLE (
            ID NUMBER
        )
        """,
        False
    ),

    (
        "RBAC-025",
        """
        CREATE VIEW
        HEALTHCARE_DEV.BRONZE.RBAC_UNAUTHORIZED_VIEW
        AS SELECT 1 AS ID
        """,
        False
    ),

    (
        "RBAC-026",
        """
        ALTER TABLE HEALTHCARE_DEV.BRONZE.RBAC_TEST_PATIENTS
        ADD COLUMN UNAUTHORIZED_COLUMN VARCHAR(100)
        """,
        False
    ),

    (
        "RBAC-027",
        """
        DROP TABLE
        HEALTHCARE_DEV.BRONZE.RBAC_TEST_PATIENTS
        """,
        False
    ),

    # Silver DDL and DML permission validation

    (
        "RBAC-028",
        """
        CREATE TABLE HEALTHCARE_DEV.SILVER.RBAC_TEST_SILVER_PATIENTS (
            PATIENT_ID NUMBER(10,0) NOT NULL,
            FIRST_NAME VARCHAR(100),
            LAST_NAME VARCHAR(100),
            STATE VARCHAR(50)
        )
        """,
        True
    ),

    (
        "RBAC-029",
        """
        INSERT INTO HEALTHCARE_DEV.SILVER.RBAC_TEST_SILVER_PATIENTS
            (PATIENT_ID, FIRST_NAME, LAST_NAME, STATE)
        VALUES
            (1001, 'John', 'Test', 'FL'),
            (1002, 'Mary', 'Test', 'TX'),
            (1003, 'David', 'Test', 'CA')
        """,
        True
    ),

    (
        "RBAC-030",
        """
        SELECT *
        FROM HEALTHCARE_DEV.SILVER.RBAC_TEST_SILVER_PATIENTS
        """,
        True
    ),

    (
        "RBAC-031",
        """
        UPDATE HEALTHCARE_DEV.SILVER.RBAC_TEST_SILVER_PATIENTS
        SET STATE = 'GA'
        WHERE PATIENT_ID = 1001
        """,
        True
    ),

    (
        "RBAC-032",
        """
        DELETE FROM HEALTHCARE_DEV.SILVER.RBAC_TEST_SILVER_PATIENTS
        WHERE PATIENT_ID = 1003
        """,
        True
    ),

    (
        "RBAC-033",
        """
        MERGE INTO
            HEALTHCARE_DEV.SILVER.RBAC_TEST_SILVER_PATIENTS AS T
        USING (
            SELECT
                1002 AS PATIENT_ID,
                'Mary' AS FIRST_NAME,
                'Test' AS LAST_NAME,
                'WA' AS STATE

            UNION ALL

            SELECT
                1004,
                'Sarah',
                'Test',
                'NY'
        ) AS S
        ON T.PATIENT_ID = S.PATIENT_ID

        WHEN MATCHED THEN
            UPDATE SET
                T.FIRST_NAME = S.FIRST_NAME,
                T.LAST_NAME = S.LAST_NAME,
                T.STATE = S.STATE

        WHEN NOT MATCHED THEN
            INSERT (
                PATIENT_ID,
                FIRST_NAME,
                LAST_NAME,
                STATE
            )
            VALUES (
                S.PATIENT_ID,
                S.FIRST_NAME,
                S.LAST_NAME,
                S.STATE
            )
        """,
        True
    ),

    (
        "RBAC-034",
        """
        ALTER TABLE
            HEALTHCARE_DEV.SILVER.RBAC_TEST_SILVER_PATIENTS
        ADD COLUMN UPDATED_TIMESTAMP TIMESTAMP_NTZ
        """,
        True
    ),

    (
        "RBAC-035",
        """
        CREATE VIEW
            HEALTHCARE_DEV.SILVER.RBAC_TEST_SILVER_PATIENTS_VW
        AS
        SELECT
            PATIENT_ID,
            FIRST_NAME,
            LAST_NAME,
            STATE
        FROM HEALTHCARE_DEV.SILVER.RBAC_TEST_SILVER_PATIENTS
        """,
        True
    ),

    (
        "RBAC-036",
        """
        SELECT *
        FROM HEALTHCARE_DEV.SILVER.RBAC_TEST_SILVER_PATIENTS_VW
        """,
        True
    ),

    (
        "RBAC-037",
        """
        DROP VIEW
            HEALTHCARE_DEV.SILVER.RBAC_TEST_SILVER_PATIENTS_VW
        """,
        True
    ),

    (
        "RBAC-038",
        """
        TRUNCATE TABLE
            HEALTHCARE_DEV.SILVER.RBAC_TEST_SILVER_PATIENTS
        """,
        True
    ),

    (
        "RBAC-039",
        """
        DROP TABLE
            HEALTHCARE_DEV.SILVER.RBAC_TEST_SILVER_PATIENTS
        """,
        True
    ),

]


# =====================================================
# Gold DDL and DML permission validation
# Reuse Silver test definitions
# =====================================================

GOLD_TEST_CASES = [
    (
        f"RBAC-{int(test_id.split('-')[1]) + 12:03d}",

        sql.replace(
            "HEALTHCARE_DEV.SILVER.",
            "HEALTHCARE_DEV.GOLD."
        ).replace(
            "RBAC_TEST_SILVER_",
            "RBAC_TEST_GOLD_"
        ),

        expected_allowed
    )

    for test_id, sql, expected_allowed in TEST_CASES

    if 28 <= int(test_id.split("-")[1]) <= 39
]

TEST_CASES.extend(GOLD_TEST_CASES)


# =====================================================
# Cross-schema transformation validation
# =====================================================

CROSS_SCHEMA_TEST_CASES = [

    (
        "RBAC-052",
        """
        SELECT COUNT(*)
        FROM HEALTHCARE_DEV.BRONZE.RBAC_TEST_PATIENTS
        """,
        True
    ),

    (
        "RBAC-053",
        """
        CREATE TABLE
            HEALTHCARE_DEV.SILVER.RBAC_TEST_PATIENTS_CLEAN
        AS
        SELECT
            PATIENT_ID,
            TRIM(FIRST_NAME) AS FIRST_NAME,
            TRIM(LAST_NAME) AS LAST_NAME,
            UPPER(TRIM(GENDER)) AS GENDER,
            DATE_OF_BIRTH,
            UPPER(TRIM(STATE)) AS STATE,
            INGESTION_TIMESTAMP,
            CURRENT_TIMESTAMP() AS PROCESSED_TIMESTAMP
        FROM HEALTHCARE_DEV.BRONZE.RBAC_TEST_PATIENTS
        WHERE PATIENT_ID IS NOT NULL
        """,
        True
    ),

    (
        "RBAC-054",
        """
        SELECT COUNT(*)
        FROM HEALTHCARE_DEV.SILVER.RBAC_TEST_PATIENTS_CLEAN
        """,
        True
    ),

    (
        "RBAC-055",
        """
        SELECT COUNT(DISTINCT PATIENT_ID)
        FROM HEALTHCARE_DEV.SILVER.RBAC_TEST_PATIENTS_CLEAN
        """,
        True
    ),

    (
        "RBAC-056",
        """
        SELECT COUNT(*)
        FROM HEALTHCARE_DEV.SILVER.RBAC_TEST_PATIENTS_CLEAN
        WHERE PATIENT_ID IS NULL
        """,
        True
    ),

    (
        "RBAC-057",
        """
        CREATE TABLE
            HEALTHCARE_DEV.GOLD.RBAC_TEST_PATIENT_SUMMARY
        AS
        SELECT
            STATE,
            COUNT(*) AS PATIENT_COUNT,
            CURRENT_TIMESTAMP() AS PROCESSED_TIMESTAMP
        FROM HEALTHCARE_DEV.SILVER.RBAC_TEST_PATIENTS_CLEAN
        GROUP BY STATE
        """,
        True
    ),

    (
        "RBAC-058",
        """
        SELECT COUNT(*)
        FROM HEALTHCARE_DEV.GOLD.RBAC_TEST_PATIENT_SUMMARY
        """,
        True
    ),

    (
        "RBAC-059",
        """
        SELECT SUM(PATIENT_COUNT)
        FROM HEALTHCARE_DEV.GOLD.RBAC_TEST_PATIENT_SUMMARY
        """,
        True
    ),

    (
        "RBAC-060",
        """
        SELECT
            (
                SELECT COUNT(*)
                FROM HEALTHCARE_DEV.BRONZE.RBAC_TEST_PATIENTS
            )
            -
            (
                SELECT COUNT(*)
                FROM HEALTHCARE_DEV.SILVER.RBAC_TEST_PATIENTS_CLEAN
            )
        """,
        True
    ),

    (
        "RBAC-061",
        """
        SELECT
            (
                SELECT COUNT(*)
                FROM HEALTHCARE_DEV.SILVER.RBAC_TEST_PATIENTS_CLEAN
            )
            -
            (
                SELECT SUM(PATIENT_COUNT)
                FROM HEALTHCARE_DEV.GOLD.RBAC_TEST_PATIENT_SUMMARY
            )
        """,
        True
    ),

    (
        "RBAC-062",
        """
        SELECT PATIENT_COUNT
        FROM HEALTHCARE_DEV.GOLD.RBAC_TEST_PATIENT_SUMMARY
        WHERE STATE = 'FL'
        """,
        True
    ),

    (
        "RBAC-063",
        """
        DROP TABLE
            HEALTHCARE_DEV.GOLD.RBAC_TEST_PATIENT_SUMMARY
        """,
        True
    ),

    (
        "RBAC-064",
        """
        DROP TABLE
            HEALTHCARE_DEV.SILVER.RBAC_TEST_PATIENTS_CLEAN
        """,
        True
    ),
]

TEST_CASES.extend(CROSS_SCHEMA_TEST_CASES)

# Expected scalar results for data validation

EXPECTED_SCALAR_RESULTS = {
    "RBAC-052": 5,
    "RBAC-054": 5,
    "RBAC-055": 5,
    "RBAC-056": 0,
    "RBAC-058": 4,
    "RBAC-059": 5,
    "RBAC-060": 0,
    "RBAC-061": 0,
    "RBAC-062": 2,
}

VERIFIED_RESOURCE_DENIAL_TESTS = {
    "RBAC-002",
    "RBAC-003",
    "RBAC-005",
    "RBAC-006",
    "RBAC-012",
    "RBAC-013",
    "RBAC-014",
    "RBAC-015",
    "RBAC-016",
    "RBAC-017",
    "RBAC-020",
    "RBAC-021",
    "RBAC-022",
    "RBAC-023",
    "RBAC-026",
    "RBAC-027",
}

def test_rbac():

    passed = 0
    failed = 0

    print("=" * 70)
    print("SNOWFLAKE RBAC VALIDATION")
    print("=" * 70)

    with get_snowflake_connection() as connection:

        with connection.cursor() as cursor:

            for test_id, sql, expected_allowed in TEST_CASES:

                # Reset session before every test
                cursor.execute("USE ROLE DBT_DEV_ROLE")
                cursor.execute("USE SECONDARY ROLES NONE")
                cursor.execute("USE WAREHOUSE DEV_WH")
                cursor.execute(
                    "USE DATABASE HEALTHCARE_DEV"
                )
                cursor.execute("USE SCHEMA SILVER")

                expected = (
                    "ALLOWED" if expected_allowed
                    else "DENIED"
                )

                print(f"\nTest ID  : {test_id}")
                print(f"SQL      : {sql}")
                print(f"Expected : {expected}")


                try:
                    cursor.execute(sql)
                    actual = "ALLOWED"

                    # Validate expected data results
                    if test_id in EXPECTED_SCALAR_RESULTS:

                        rows = cursor.fetchall()

                        expected_result = EXPECTED_SCALAR_RESULTS[test_id]

                        if len(rows) == 1 and len(rows[0]) == 1:
                            actual_result = rows[0][0]
                        else:
                            actual_result = None

                        print(f"Expected Result : {expected_result}")
                        print(f"Actual Result   : {actual_result}")

                        if actual_result == expected_result:
                            print("Data Validation : PASS")
                        else:
                            print("Data Validation : FAIL")
                            actual = "DATA_MISMATCH"

                except ProgrammingError as error:

                    message = str(error).lower()
                    error_code = error.errno
                    sqlstate = error.sqlstate

                    denial_indicators = (
                        "not authorized",
                        "insufficient privileges",
                        "access control error",
                        "not granted",
                        "not assigned",
                    )

                    # Explicit authorization failure
                    if sqlstate == "42501" or any(
                        indicator in message
                        for indicator in denial_indicators
                    ):
                        actual = "DENIED"

                    # Administratively verified resources
                    elif (
                        not expected_allowed
                        and error_code == 2043
                        and test_id in VERIFIED_RESOURCE_DENIAL_TESTS
                    ):
                        actual = "DENIED"

                    # Unexpected SQL execution failure
                    else:
                        actual = "ERROR"

                    print(f"Error Code : {error_code}")
                    print(f"SQLSTATE   : {sqlstate}")
                    print(f"Details    : {error}")

                if actual == expected:
                    passed += 1
                    status = "PASS"
                else:
                    failed += 1
                    status = "FAIL"

                print(f"Actual   : {actual}")
                print(f"Status   : {status}")

                # Stop execution when any test fails
                if actual != expected:
                    raise RuntimeError(
                        f"RBAC validation failed: {test_id}. "
                        f"Expected {expected}, received {actual}. "
                        "Stopping further tests."
                    )

    print("\n" + "=" * 70)
    print("RBAC TEST SUMMARY")
    print("=" * 70)
    print(f"Total Tests : {len(TEST_CASES)}")
    print(f"Passed      : {passed}")
    print(f"Failed      : {failed}")
    print("=" * 70)

    if failed:
        raise SystemExit(1)


if __name__ == "__main__":
    test_rbac()
