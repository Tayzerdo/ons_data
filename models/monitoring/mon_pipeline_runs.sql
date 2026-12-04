{#
    Grain: one pipeline run (run_id). A run of `python -m pipeline` has
    ingestion steps and dbt nodes; a plain dbt command has only dbt nodes.
    dsc_failed_step and dsc_failed_dbt_nodes say where a failed run broke;
    mon_pipeline_issues has the error messages.
#}
with steps as (

    select
        cod_run_id,
        min(dtm_started) as dtm_started,
        max(dtm_finished) as dtm_finished,
        count(*) as num_steps,
        count(*) filter (where dsc_status = 'failed') as num_failed_steps,
        count(*) filter (where dsc_status = 'skipped') as num_skipped_steps,
        count(*) filter (where dsc_status in ('running', 'interrupted')) as num_unfinished_steps,
        sum(num_rows_loaded) as num_rows_loaded,
        arg_min(dsc_step, dtm_started)
            filter (where dsc_status in ('failed', 'interrupted', 'running')) as dsc_failed_step
    from {{ ref('stg_ops_pipeline_runs') }}
    group by cod_run_id

),

dbt_nodes as (

    select
        cod_run_id,
        min(dtm_recorded) as dtm_recorded,
        count(*) as num_dbt_nodes,
        count(*) filter (where dsc_status in ('error', 'fail')) as num_dbt_errors,
        count(*) filter (where dsc_status = 'warn') as num_dbt_warnings,
        count(*) filter (where dsc_status = 'skipped') as num_dbt_skipped,
        string_agg(dsc_node_name, ', ' order by dsc_node_name)
            filter (where dsc_status in ('error', 'fail')) as dsc_failed_dbt_nodes
    from {{ ref('stg_ops_dbt_results') }}
    group by cod_run_id

)

select
    coalesce(steps.cod_run_id, dbt_nodes.cod_run_id) as cod_run_id,
    coalesce(steps.dtm_started, dbt_nodes.dtm_recorded) as dtm_run_started,
    greatest(steps.dtm_finished, dbt_nodes.dtm_recorded) as dtm_run_finished,
    case
        when coalesce(steps.num_failed_steps, 0) > 0
            or coalesce(dbt_nodes.num_dbt_errors, 0) > 0 then 'failed'
        when coalesce(steps.num_unfinished_steps, 0) > 0 then 'unfinished'
        when coalesce(steps.num_skipped_steps, 0) > 0
            or coalesce(dbt_nodes.num_dbt_warnings, 0) > 0 then 'success with warnings'
        else 'success'
    end as dsc_run_status,
    steps.dsc_failed_step,
    dbt_nodes.dsc_failed_dbt_nodes,
    coalesce(steps.num_steps, 0) as num_steps,
    coalesce(steps.num_failed_steps, 0) as num_failed_steps,
    coalesce(steps.num_skipped_steps, 0) as num_skipped_steps,
    steps.num_rows_loaded,
    coalesce(dbt_nodes.num_dbt_nodes, 0) as num_dbt_nodes,
    coalesce(dbt_nodes.num_dbt_errors, 0) as num_dbt_errors,
    coalesce(dbt_nodes.num_dbt_warnings, 0) as num_dbt_warnings,
    coalesce(dbt_nodes.num_dbt_skipped, 0) as num_dbt_skipped
from steps
full outer join dbt_nodes
    on steps.cod_run_id = dbt_nodes.cod_run_id
order by dtm_run_started desc
