{#
    Normalize an ONS / ANEEL identifier: trim, lowercase and treat the source
    placeholders '-' and '' as NULL. Trim runs first so padded values such as
    'BASA1 ' (CHAR(6) in modalidade_usina) or ' - ' are handled.
#}
{% macro clean_id(column) -%}
    nullif(nullif(lower(trim({{ column }})), '-'), '')
{%- endmacro %}
