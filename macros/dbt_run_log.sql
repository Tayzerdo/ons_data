{#
    Run log of dbt: one row per executed node (model, test, seed, snapshot) in
    ops.dbt_results, written by the on-run-end hook. On-run-end also runs when
    the build fails, so failed models and tests are recorded with their error.

    run_id is the pipeline run id (PIPELINE_RUN_ID, set by `python -m pipeline`),
    so dbt nodes can be joined to the ingestion steps of the same run; a plain
    `dbt build` uses its invocation_id instead. The table is created by the
    on-run-start hook so downstream monitoring models can always read it.
#}

{% macro create_dbt_results_table() %}
    create schema if not exists ops;
    create table if not exists ops.dbt_results (
        run_id varchar not null,
        invocation_id varchar not null,
        command varchar,
        unique_id varchar not null,
        resource_type varchar,
        node_name varchar,
        status varchar,
        failures bigint,
        execution_seconds double,
        message varchar,
        recorded_at timestamptz not null
    )
{% endmacro %}


{% macro log_dbt_results(results) %}
    {#- Only commands that execute nodes (not compile, docs generate, ...) -#}
    {%- if not execute or flags.WHICH not in ['build', 'run', 'test', 'seed', 'snapshot'] or not results -%}
        select 1
    {%- else -%}
        {%- set run_id = env_var('PIPELINE_RUN_ID', invocation_id) -%}
        {%- set rows = [] -%}
        {%- for result in results -%}
            {%- set message = (result.message | string)[:2000] if result.message is not none else none -%}
            {%- do rows.append(
                "("
                ~ quote_or_null(run_id) ~ ", "
                ~ quote_or_null(invocation_id) ~ ", "
                ~ quote_or_null(flags.WHICH) ~ ", "
                ~ quote_or_null(result.node.unique_id) ~ ", "
                ~ quote_or_null(result.node.resource_type) ~ ", "
                ~ quote_or_null(result.node.name) ~ ", "
                ~ quote_or_null(result.status) ~ ", "
                ~ (result.failures if result.failures is not none else 'null') ~ ", "
                ~ (result.execution_time | round(3)) ~ ", "
                ~ quote_or_null(message) ~ ", "
                ~ "current_timestamp)"
            ) -%}
        {%- endfor %}
        insert into ops.dbt_results values
        {{ rows | join(',\n') }}
    {%- endif -%}
{% endmacro %}


{% macro quote_or_null(value) -%}
    {%- if value is none -%}null{%- else -%}'{{ value | string | replace("'", "''") }}'{%- endif -%}
{%- endmacro %}
