{#
    Grain: one problem in a run: a pipeline step or dbt node that did not succeed.
    Answers "where did it break, and why?". Ordered newest run first.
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

)

select
    *,
    dsc_status in ('failed', 'interrupted', 'running', 'error', 'fail') as is_blocking
from (
    select * from steps
    union all
    select * from dbt_nodes
)
order by dtm_recorded desc
