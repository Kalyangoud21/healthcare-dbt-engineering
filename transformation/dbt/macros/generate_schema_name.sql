{% macro generate_schema_name(custom_schema_name, node) -%}

    {%- set target_name = target.name | lower -%}

    {%- if target_name == 'ci' -%}

    {%- if not (target.schema | upper).startswith('DBT_CLOUD_PR_') -%}
        {{ exceptions.raise_compiler_error(
            'CI execution requires an isolated PR schema.'
        ) }}
    {%- endif -%}

    {{ target.schema }}

    {%- elif target_name == 'dev' -%}

        {%- set username = target.user | upper -%}

        {%- if username.endswith('_DBT_DEV') -%}
            {%- set username = username[:-8] -%}
        {%- endif -%}

        {%- set developer_schema = 'DBT_' ~ username -%}

        {%- if custom_schema_name is none -%}

            {{ developer_schema }}

        {%- else -%}

            {{ developer_schema }}_{{ custom_schema_name | trim | upper }}

        {%- endif -%}

    {%- elif target_name in ['shared_dev', 'qa', 'prod'] -%}

        {%- if custom_schema_name is none -%}

            {{ target.schema }}

        {%- else -%}

            {{ custom_schema_name | trim | upper }}

        {%- endif -%}

    {%- else -%}

        {%- if custom_schema_name is none -%}

            {{ target.schema }}

        {%- else -%}

            {{ target.schema }}_{{ custom_schema_name | trim | upper }}

        {%- endif -%}

    {%- endif -%}

{%- endmacro %}