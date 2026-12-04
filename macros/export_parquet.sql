{#
    Write a model to <ml_export_dir>/<model name>.parquet after it is built, so
    notebooks can read it (pandas.read_parquet, polars.read_parquet) without
    opening the database. The directory (default data/ml, committed with a
    .gitkeep) must exist; DuckDB does not create it. Set the var ml_export_dir
    to write elsewhere, or 'none' to skip the export.
#}
{% macro export_parquet(relation) -%}
    {%- set export_dir = var('ml_export_dir', 'data/ml') -%}
    {%- if export_dir == 'none' -%}
        select 1
    {%- else -%}
        copy (select * from {{ relation }})
        to '{{ export_dir }}/{{ relation.identifier }}.parquet'
        (format parquet, compression zstd)
    {%- endif -%}
{%- endmacro %}
