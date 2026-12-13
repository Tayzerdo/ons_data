{#
    Grain: one problem in a run: a pipeline step or dbt node that did not succeed.
    Answers "where did it break, and why?". Ordered newest run first.
    dtm_run_started and dsc_run_type come from mon_pipeline_runs: filter runs
    by start time, since dbt-only run ids are UUIDs and do not sort by time.
#}
with steps as (

    select
        cod_run_id,
        'pipeline step' as dsc_issue_source,
        dsc_step as dsc_name,
        cast(null as varchar) as dsc_resource_type,
        dsc_status,
        cast(null as bigint) as num_failures,
        coalesce(dtm_finished, dtm_started) as dtm_recorded,
        case
            when dsc_status = 'running' then 'Not finished: still running, or the process was killed'
            else dsc_message
        end as dsc_message
    from {{ ref('stg_ops_pipeline_runs') }}
    where dsc_status <> 'success'

),

dbt_nodes as (

    select
        cod_run_id,
        'dbt node' as dsc_issue_source,
        dsc_node_name as dsc_name,
        dsc_resource_type,
        dsc_status,
        num_failures,
        dtm_recorded,
        dsc_message
    from {{ ref('stg_ops_dbt_results') }}
    where dsc_status in ('error', 'fail', 'warn', 'skipped')

),

issues as (

    select * from steps
    union all
    select * from dbt_nodes

)

select
    issues.cod_run_id,
    runs.dtm_run_started,
    runs.dsc_run_type,
    issues.dsc_issue_source,
    issues.dsc_name,
    issues.dsc_resource_type,
    issues.dsc_status,
    issues.num_failures,
    issues.dtm_recorded,
    issues.dsc_message,
    issues.dsc_status in ('failed', 'interrupted', 'running', 'error', 'fail') as is_blocking
from issues
left join {{ ref('mon_pipeline_runs') }} as runs
    on issues.cod_run_id = runs.cod_run_id
order by runs.dtm_run_started desc, issues.dtm_recorded desc
