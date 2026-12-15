
"""
Healthcare Data Engineering Project
Snowflake connectivity validation.

Purpose:
Validate RSA key-pair authentication and
Snowflake session context.
"""

from scripts.snowflake.snowflake_connection import (
    get_snowflake_connection
)


def test_connection():

    print("=" * 60)
    print("SNOWFLAKE CONNECTION TEST")
    print("=" * 60)

    connection = None

    try:
        print("Establishing Snowflake connection...")

        connection = get_snowflake_connection()

        print("Snowflake connection established successfully.")

        with connection.cursor() as cursor:

            # Disable secondary roles
            cursor.execute("USE SECONDARY ROLES NONE")

            # Validate active session context
            cursor.execute("""
                SELECT
                    CURRENT_USER(),
                    CURRENT_ROLE(),
                    CURRENT_WAREHOUSE(),
                    CURRENT_DATABASE(),
                    CURRENT_SCHEMA(),
                    CURRENT_SECONDARY_ROLES(),
                    CURRENT_VERSION()
            """)

            result = cursor.fetchone()

            print("\nSNOWFLAKE SESSION DETAILS")
            print("-" * 60)

            print(f"Current User            : {result[0]}")
            print(f"Current Role            : {result[1]}")
            print(f"Current Warehouse       : {result[2]}")
            print(f"Current Database        : {result[3]}")
            print(f"Current Schema          : {result[4]}")
            print(f"Current Secondary Roles : {result[5]}")
            print(f"Snowflake Version       : {result[6]}")

            print("\nConnection test completed successfully.")

    except Exception as error:

        print("\nSnowflake connection test failed.")
        print(f"Error Type: {type(error).__name__}")
        print(f"Error Message: {error}")

        raise

    finally:

        if connection is not None:
            connection.close()
            print("Snowflake connection closed.")

        print("=" * 60)


if __name__ == "__main__":
    test_connection()
