{#
    Grain: one alert. The alert rules of the pipeline, evaluated live over the
    run log (a view), newest run first. pipeline/alerts.py reads the alerts of
    the run that just finished and sends them to the log and logs/alerts.jsonl.

    Rules:
    - run_failed (critical): a pipeline step or dbt node failed.
    - previous_run_unfinished (critical): the run before this one never
      finished (e.g. the process was killed), so it could not alert itself.
    - new_dbt_warning (warning): a dbt test warns that did not warn the last
      time it actually ran (skipped executions, e.g. after an upstream failure,
      are ignored), or its failing rows grew by more than
      var('alert_warning_growth_pct') percent. Known warnings that grow with
      the data (e.g. missing values in each new load) do not alert every run.
    - stale_data (warning): the latest generation hour is older than
      var('alert_stale_data_hours') (Brasília local time, like the source).
      Attached to the latest run.
#}
with runs as (

    select
        cod_run_id,
        dtm_run_started,
        dsc_run_status,
        dsc_failed_step,
        dsc_failed_dbt_nodes,
        lag(cod_run_id) over (order by dtm_run_started) as cod_previous_run_id,
        lag(dsc_run_status) over (order by dtm_run_started) as dsc_previous_run_status,
        row_number() over (order by dtm_run_started desc) as num_run_recency
    from {{ ref('mon_pipeline_runs') }}

),

-- Every executed dbt node (skipped executions do not count), one per node and
-- run: the latest attempt (an Airflow retry runs dbt again under the same run id)
node_executions as (

    select
        results.cod_run_id,
        results.dsc_node_name,
        results.dsc_status,
        results.num_failures,
        results.dsc_message,
        runs.dtm_run_started
    from {{ ref('stg_ops_dbt_results') }} as results
    inner join runs
        on results.cod_run_id = runs.cod_run_id
    where results.dsc_status in ('pass', 'warn', 'fail', 'error', 'success')
    qualify row_number() over (
        partition by results.cod_run_id, results.dsc_node_name
        order by results.dtm_recorded desc
    ) = 1

),

-- Each execution with the previous one that actually ran, for warning comparison
executions as (

    select
        *,
        lag(dsc_status) over node_history as dsc_previous_status,
        lag(num_failures) over node_history as num_previous_failures
    from node_executions
    window node_history as (partition by dsc_node_name order by dtm_run_started)

),

failed_runs as (

    select
        cod_run_id,
        'run_failed' as dsc_alert_rule,
        'critical' as dsc_severity,
        coalesce(dsc_failed_step, 'dbt_build') as dsc_alert_subject,
        'Run failed'
        || coalesce(' at step ' || dsc_failed_step, '')
        || coalesce('; failed dbt nodes: ' || dsc_failed_dbt_nodes, '')
        || '. Details in monitoring.mon_pipeline_issues.' as dsc_alert_message
    from runs
    where dsc_run_status = 'failed'

),

unfinished_previous_runs as (

    select
        cod_run_id,
        'previous_run_unfinished' as dsc_alert_rule,
        'critical' as dsc_severity,
        cod_previous_run_id as dsc_alert_subject,
        'Previous run ' || cod_previous_run_id
        || ' did not finish (killed or interrupted); check logs/pipeline.log.'
            as dsc_alert_message
    from runs
    where dsc_previous_run_status = 'unfinished'

),

new_warnings as (

    select
        cod_run_id,
        'new_dbt_warning' as dsc_alert_rule,
        'warning' as dsc_severity,
        dsc_node_name as dsc_alert_subject,
        case
            when dsc_previous_status is distinct from 'warn'
                then 'New dbt warning: '
            else 'dbt warning grew from '
                || num_previous_failures || ' to ' || num_failures || ' rows: '
        end || coalesce(dsc_message, dsc_node_name) as dsc_alert_message
    from executions
    where dsc_status = 'warn'
        and (
            dsc_previous_status is distinct from 'warn'
            or num_failures > num_previous_failures
                * (1 + {{ var('alert_warning_growth_pct') }} / 100.0)
        )

),

latest_generation as (

    select max(dtm_power_generation) as dtm_latest_generation
    from {{ ref('stg_power_generation') }}

),

stale_data as (

    select
        runs.cod_run_id,
        'stale_data' as dsc_alert_rule,
        'warning' as dsc_severity,
        'generation' as dsc_alert_subject,
        'Latest generation hour is ' || strftime(latest.dtm_latest_generation, '%Y-%m-%d %H:%M')
        || ' (' || date_diff('hour', latest.dtm_latest_generation,
            cast(now() at time zone 'America/Sao_Paulo' as timestamp))
        || ' hours ago, threshold {{ var("alert_stale_data_hours") }}).' as dsc_alert_message
    from runs
    cross join latest_generation as latest
    where runs.num_run_recency = 1
        and date_diff('hour', latest.dtm_latest_generation,
            cast(now() at time zone 'America/Sao_Paulo' as timestamp))
        > {{ var('alert_stale_data_hours') }}

),

alerts as (

    select * from failed_runs
    union all
    select * from unfinished_previous_runs
    union all
    select * from new_warnings
    union all
    select * from stale_data

)

select
    alerts.cod_run_id,
    runs.dtm_run_started,
    alerts.dsc_alert_rule,
    alerts.dsc_severity,
    alerts.dsc_alert_subject,
    alerts.dsc_alert_message
from alerts
inner join runs
    on alerts.cod_run_id = runs.cod_run_id
order by runs.dtm_run_started desc, alerts.dsc_severity, alerts.dsc_alert_rule
