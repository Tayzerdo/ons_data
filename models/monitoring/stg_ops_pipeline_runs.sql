{#
    Grain: one pipeline step execution.
    ops.pipeline_runs exists only after the first Python step ran, so it is read
    with optional_source (empty before that, e.g. in CI or on a dbt-only setup).
#}
with source as (

    {{ optional_source(
        'ops', 'pipeline_runs',
        {
            'run_id': 'varchar', 'step_id': 'varchar', 'step': 'varchar',
            'status': 'varchar', 'started_at': 'timestamptz', 'finished_at': 'timestamptz',
            'duration_seconds': 'double', 'rows_loaded': 'bigint', 'message': 'varchar'
        },
        'no pipeline step recorded yet. Run: python -m pipeline'
    ) }}

)

select
    run_id as cod_run_id,
    step_id as cod_step_id,
    step as dsc_step,
    status as dsc_status,
    started_at as dtm_started,
    finished_at as dtm_finished,
    duration_seconds as val_duration_seconds,
    rows_loaded as num_rows_loaded,
    message as dsc_message
from source
