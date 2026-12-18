{% macro validate_schema_routing() %}

    {{ log("Target name: " ~ target.name, info=True) }}

    {{ log("Snowflake user: " ~ target.user, info=True) }}

    {{ log("Target database: " ~ target.database, info=True) }}

    {{ log("Default schema: " ~ target.schema, info=True) }}

    {{ log("Silver schema: " ~
        generate_schema_name('SILVER', none),
        info=True) }}

    {{ log("Gold schema: " ~
        generate_schema_name('GOLD', none),
        info=True) }}

{% endmacro %}