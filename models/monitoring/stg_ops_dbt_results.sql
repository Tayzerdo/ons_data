{#
    Grain: one dbt node execution. The table is created by the on-run-start hook,
    so it always exists when dbt runs.
#}
select
    run_id as cod_run_id,
    invocation_id as cod_invocation_id,
    command as dsc_command,
    unique_id as cod_node_id,
    resource_type as dsc_resource_type,
    node_name as dsc_node_name,
    status as dsc_status,
    failures as num_failures,
    execution_seconds as val_execution_seconds,
    message as dsc_message,
    recorded_at as dtm_recorded
from {{ source('ops', 'dbt_results') }}
