{#
    Select from a raw source that may not have been loaded yet (optional
    enrichment such as plant locations). When the table does not exist, return
    an empty relation with the given columns ({name: type}) and log a hint, so
    downstream models still build.
#}
{% macro optional_source(source_name, table_name, columns, hint) -%}
    {%- set relation = source(source_name, table_name) -%}
    {%- set existing = adapter.get_relation(
        database=relation.database,
        schema=relation.schema,
        identifier=relation.identifier
    ) if execute else none -%}

    {%- if not execute or existing is not none -%}
    select * from {{ relation }}
    {%- else -%}
    {{ log(relation.schema ~ "." ~ relation.identifier ~ " not found: " ~ hint, info=true) }}
    select
        {%- for name, type in columns.items() %}
        null::{{ type }} as {{ name }}{{ "," if not loop.last }}
        {%- endfor %}
    where false
    {%- endif -%}
{%- endmacro %}
