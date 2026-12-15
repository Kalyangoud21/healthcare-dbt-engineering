
"""
Healthcare Data Engineering Project
Reusable Snowflake connection utility.

Authentication: RSA key-pair (JWT)
Credentials: Runtime environment variables
"""

import os
from pathlib import Path
from getpass import getpass

import snowflake.connector
from cryptography.hazmat.primitives import serialization


def get_snowflake_connection():
    """
    Establish a Snowflake connection using RSA
    key-pair authentication.
    """

    # 1. Retrieve connection configuration
    account = os.environ["SNOWFLAKE_ACCOUNT"]
    user = os.environ["SNOWFLAKE_USER"]
    role = os.environ["SNOWFLAKE_ROLE"]
    warehouse = os.environ["SNOWFLAKE_WAREHOUSE"]
    database = os.environ["SNOWFLAKE_DATABASE"]
    schema = os.environ["SNOWFLAKE_SCHEMA"]

    # 2. Retrieve encrypted private key path
    private_key_path = Path(
        os.environ["SNOWFLAKE_PRIVATE_KEY_PATH"]
    )

    if not private_key_path.is_file():
        raise FileNotFoundError(
            "Snowflake private key file not found."
        )

    # 3. Retrieve passphrase securely
    passphrase = os.getenv(
        "SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"
    )

    if not passphrase:
        passphrase = getpass(
            "Enter Snowflake private key passphrase: "
        )

    # 4. Decrypt the private key in memory
    private_key = serialization.load_pem_private_key(
        private_key_path.read_bytes(),
        password=passphrase.encode("utf-8")
    )

    # 5. Convert private key to DER format
    private_key_der = private_key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption()
    )

    # 6. Establish Snowflake connection
    connection = snowflake.connector.connect(
        account=account,
        user=user,
        authenticator="SNOWFLAKE_JWT",
        private_key=private_key_der,
        role=role,
        warehouse=warehouse,
        database=database,
        schema=schema,
        login_timeout=30,
        enable_server_session_keep_alive_auto_detection=False,
        session_parameters={
            "QUERY_TAG": "HEALTHCARE_CONNECTION_TEST"
        }
    )

    return connection
