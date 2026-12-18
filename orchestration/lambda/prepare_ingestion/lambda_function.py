import os
import json
import logging

import boto3
import snowflake.connector

from cryptography.hazmat.primitives import serialization


logger = logging.getLogger()
logger.setLevel(logging.INFO)


# --------------------------------------------------
# 1. Retrieve Snowflake credentials
# --------------------------------------------------

def get_snowflake_secret():

    secret_name = os.environ["SNOWFLAKE_SECRET_NAME"]

    client = boto3.client("secretsmanager")

    response = client.get_secret_value(
        SecretId=secret_name
    )

    secret = json.loads(response["SecretString"])

    logger.info("Snowflake secret retrieved successfully")

    return secret


# --------------------------------------------------
# 2. Establish Snowflake connection
# --------------------------------------------------

def get_snowflake_connection():

    secret = get_snowflake_secret()

    # Extract private key from Secrets Manager
    private_key = secret["private_key"]

    # Handle serialized PowerShell objects
    if isinstance(private_key, dict):
        private_key = private_key.get("value")

    # Validate private key format
    if not isinstance(private_key, str) or not private_key.strip():
        raise ValueError(
            "Invalid private key format in Snowflake secret"
            )

    # Normalize PEM line breaks
    private_key_pem = private_key.replace("\\n", "\n").strip()

    logger.info("Snowflake private key extracted successfully")

    passphrase = secret.get("private_key_passphrase")

    private_key = serialization.load_pem_private_key(
        private_key_pem.encode("utf-8"),
        password=(
            passphrase.encode("utf-8")
            if passphrase else None
        )
    )

    private_key_der = private_key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption()
    )

    connection = snowflake.connector.connect(
        account=secret["account"],
        user=secret["user"],
        authenticator="SNOWFLAKE_JWT",
        private_key=private_key_der,
        role=os.environ["SNOWFLAKE_ROLE"],
        warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
        database=os.environ["SNOWFLAKE_DATABASE"],
        schema=os.environ["SNOWFLAKE_SCHEMA"],
        login_timeout=30,
        network_timeout=60,
        session_parameters={
            "QUERY_TAG": "HEALTHCARE_LAMBDA_PREPARE"
        }
    )

    logger.info("Snowflake connection established")

    return connection


# --------------------------------------------------
# 3. Validate Snowflake session
# --------------------------------------------------

def validate_snowflake_session(connection):

    with connection.cursor() as cursor:

        cursor.execute("USE SECONDARY ROLES NONE")

        cursor.execute("""
            SELECT
                CURRENT_USER(),
                CURRENT_ROLE(),
                CURRENT_WAREHOUSE(),
                CURRENT_DATABASE(),
                CURRENT_SCHEMA(),
                CURRENT_VERSION()
        """)

        row = cursor.fetchone()

    session = {
        "user": row[0],
        "role": row[1],
        "warehouse": row[2],
        "database": row[3],
        "schema": row[4],
        "snowflake_version": row[5]
    }

    expected = {
        "user": "SVC_GLUE_DEV",
        "role": os.environ["SNOWFLAKE_ROLE"],
        "warehouse": os.environ["SNOWFLAKE_WAREHOUSE"],
        "database": os.environ["SNOWFLAKE_DATABASE"],
        "schema": os.environ["SNOWFLAKE_SCHEMA"]
    }

    for key, value in expected.items():

        if session[key] != value:
            raise RuntimeError(
                f"Unexpected Snowflake session {key}"
            )

    logger.info("Snowflake session validated")

    return session


# --------------------------------------------------
# 4. Lambda handler
# --------------------------------------------------

def lambda_handler(event, context):

    connection = None

    try:

        connection = get_snowflake_connection()

        session = validate_snowflake_session(connection)

        return {
            "status": "SUCCESS",
            "environment": os.environ["ENVIRONMENT"],
            "secrets_manager_access": "SUCCESS",
            "snowflake_connection": "SUCCESS",
            "session": session
        }

    finally:

        if connection is not None:

            connection.close()

            logger.info("Snowflake connection closed")