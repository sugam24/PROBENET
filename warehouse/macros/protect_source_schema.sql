{% macro protect_source_schema() %}
    {% set source_schema = env_var('PROBENET_DBT_SOURCE_SCHEMA', 'public') | lower %}
    {% if target.schema | lower in ['public', source_schema] %}
        {{ exceptions.raise_compiler_error("Choose a dbt target schema separate from the operational source schema.") }}
    {% endif %}
{% endmacro %}
