{#
    Grain: one pipeline run (run_id). A run of `python -m pipeline` has
    ingestion steps and dbt nodes; a plain dbt command has only dbt nodes
    (dsc_run_type 'pipeline' or 'dbt only'; a dbt-only run's id is the dbt
    invocation id, a UUID, so filter runs by dtm_run_started, not by id).
    dsc_failed_step and dsc_failed_dbt_nodes say where a failed run broke;
    mon_pipeline_issues has the error messages.
    A step or dbt node run more than once under the same run id (an Airflow
    retry, or a task cleared and run again) counts by its latest attempt, so a
    failure fixed by a retry does not mark the run failed; the earlier attempts
    stay in mon_pipeline_issues.
#}
with step_attempts as (

    select
        *,
        min(dtm_started) over (partition by cod_run_id) as dtm_run_started,
        max(dtm_finished) over (partition by cod_run_id) as dtm_run_finished
    from {{ ref('stg_ops_pipeline_runs') }}
    qualify row_number() over (
        partition by cod_run_id, dsc_step order by dtm_started desc
    ) = 1

),

steps as (

    select
        cod_run_id,
        any_value(dtm_run_started) as dtm_started,
        any_value(dtm_run_finished) as dtm_finished,
        count(*) as num_steps,
        count(*) filter (where dsc_status = 'failed') as num_failed_steps,
        count(*) filter (where dsc_status = 'skipped') as num_skipped_steps,
        count(*) filter (where dsc_status in ('running', 'interrupted')) as num_unfinished_steps,
        sum(num_rows_loaded) as num_rows_loaded,
        arg_min(dsc_step, dtm_started)
            filter (where dsc_status in ('failed', 'interrupted', 'running')) as dsc_failed_step
    from step_attempts
    group by cod_run_id

),

dbt_attempts as (

    select
        *,
        min(dtm_recorded) over (partition by cod_run_id) as dtm_first_recorded,
        max(dtm_recorded) over (partition by cod_run_id) as dtm_last_recorded
    from {{ ref('stg_ops_dbt_results') }}
    qualify row_number() over (
        partition by cod_run_id, cod_node_id order by dtm_recorded desc
    ) = 1

),

dbt_nodes as (

    select
        cod_run_id,
        any_value(dtm_first_recorded) as dtm_recorded,
        any_value(dtm_last_recorded) as dtm_last_recorded,
        count(*) as num_dbt_nodes,
        count(*) filter (where dsc_status in ('error', 'fail')) as num_dbt_errors,
        count(*) filter (where dsc_status = 'warn') as num_dbt_warnings,
        count(*) filter (where dsc_status = 'skipped') as num_dbt_skipped,
        string_agg(dsc_node_name, ', ' order by dsc_node_name)
            filter (where dsc_status in ('error', 'fail')) as dsc_failed_dbt_nodes
    from dbt_attempts
    group by cod_run_id

)

select
    coalesce(steps.cod_run_id, dbt_nodes.cod_run_id) as cod_run_id,
    coalesce(steps.dtm_started, dbt_nodes.dtm_recorded) as dtm_run_started,
    greatest(steps.dtm_finished, dbt_nodes.dtm_last_recorded) as dtm_run_finished,
    case
        when coalesce(steps.num_failed_steps, 0) > 0
            or coalesce(dbt_nodes.num_dbt_errors, 0) > 0 then 'failed'
        when coalesce(steps.num_unfinished_steps, 0) > 0 then 'unfinished'
        when coalesce(steps.num_skipped_steps, 0) > 0
            or coalesce(dbt_nodes.num_dbt_warnings, 0) > 0 then 'success with warnings'
        else 'success'
    end as dsc_run_status,
    case
        when coalesce(steps.num_steps, 0) > 0 then 'pipeline'
        else 'dbt only'
    end as dsc_run_type,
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
