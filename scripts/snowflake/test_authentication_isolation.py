"""
Validate Snowflake RSA authentication isolation across
DEV, QA and PROD environments.

This script does not create, modify or delete Snowflake objects.
"""

import os
from pathlib import Path
from getpass import getpass

import snowflake.connector
from snowflake.connector.errors import Error
from cryptography.hazmat.primitives import serialization


ENVIRONMENTS = ("DEV", "QA", "PROD")

ACCOUNT = os.environ["SNOWFLAKE_ACCOUNT"]

KEY_DIRECTORY = (
    Path(os.environ["LOCALAPPDATA"])
    / "healthcare-dbt-engineering"
    / "keys"
)


def load_private_key(environment):
    """Decrypt the environment-specific private key."""

    key_path = (
        KEY_DIRECTORY
        / f"svc_dbt_{environment.lower()}_private_key.p8"
    )

    if not key_path.is_file():
        raise FileNotFoundError(
            f"{environment} private key file not found."
        )

    passphrase = getpass(
        f"Enter {environment} private key passphrase: "
    )

    private_key = serialization.load_pem_private_key(
        key_path.read_bytes(),
        password=passphrase.encode("utf-8"),
    )

    return private_key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )


def test_authentication(key_environment, user_environment, private_key):
    """Test a private key against a target service account."""

    expected_allowed = key_environment == user_environment

    user = f"SVC_DBT_{user_environment}"
    connection = None

    print("-" * 65)
    print(f"Private key : {key_environment}")
    print(f"Target user : {user}")
    print(
        "Expected    :",
        "ALLOW" if expected_allowed else "DENY"
    )

    try:
        connection = snowflake.connector.connect(
            account=ACCOUNT,
            user=user,
            authenticator="SNOWFLAKE_JWT",
            private_key=private_key,
            login_timeout=30,
            enable_server_session_keep_alive_auto_detection=False,
            session_parameters={
                "QUERY_TAG": "AUTHENTICATION_ISOLATION_TEST"
            },
        )

        with connection.cursor() as cursor:
            cursor.execute("SELECT CURRENT_USER()")
            actual_user = cursor.fetchone()[0]

        passed = expected_allowed and actual_user == user

        print(f"Actual user : {actual_user}")
        print("Actual      : ALLOW")

    except Error as error:

        message = str(error).lower()

        jwt_rejected = (
            error.errno == 390144
            and error.sqlstate == "28000"
            and (
                "jwt token is invalid" in message
                or "jwt token invalid" in message
                or "jwt token is not valid" in message
                )
                )

        passed = (
            not expected_allowed
            and jwt_rejected
            and connection is None
            )

        print(f"Error code  : {error.errno}")
        print(f"SQL state   : {error.sqlstate}")
        print(f"Error       : {error}")

        if jwt_rejected:
            print("Actual      : JWT REJECTED")
        else:
            print("Actual      : UNEXPECTED ERROR")

    finally:
        if connection is not None:
            connection.close()

    print("Result      :", "PASS" if passed else "FAIL")

    return passed


def main():

    print("=" * 65)
    print("SNOWFLAKE AUTHENTICATION ISOLATION TEST")
    print("=" * 65)

    results = []

    for key_environment in ENVIRONMENTS:

        private_key = load_private_key(key_environment)

        try:
            # Verify the correct key/user combination first.
            passed = test_authentication(
                key_environment,
                key_environment,
                private_key,
            )

            results.append(passed)

            if not passed:
                raise RuntimeError(
                    f"{key_environment} positive authentication "
                    "test failed. Stopping negative tests."
                )

            # Test the same key against other service accounts.
            for user_environment in ENVIRONMENTS:

                if user_environment == key_environment:
                    continue

                passed = test_authentication(
                    key_environment,
                    user_environment,
                    private_key,
                )

                results.append(passed)

                if not passed:
                    raise RuntimeError(
                        "Unexpected authentication result. "
                        "Stopping further tests."
                    )

        finally:
            del private_key

    passed_count = sum(results)
    failed_count = len(results) - passed_count

    print("=" * 65)
    print("AUTHENTICATION ISOLATION TEST SUMMARY")
    print("=" * 65)

    print(f"Total tests  : {len(results)}")
    print(f"Passed tests : {passed_count}")
    print(f"Failed tests : {failed_count}")

    print("=" * 65)

    if len(results) != 9 or failed_count:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
