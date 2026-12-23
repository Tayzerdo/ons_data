-- int_generation_entity_versions merges per-file runs in time order, which is
-- only exact if the hours of an entity in different source files never overlap
-- (runs within one file never do). A row here means two runs of the same entity
-- overlap in time, so versions could be wrong.
with ordered as (

    select
        cod_generation_entity_key,
        source_file,
        num_file_run,
        dtm_run_from,
        dtm_run_to,
        lag(source_file) over entity_runs as previous_source_file,
        lag(dtm_run_to) over entity_runs as previous_dtm_run_to
    from {{ ref('int_generation_entity_file_runs') }}
    window entity_runs as (partition by cod_generation_entity_key order by dtm_run_from, dtm_run_to)

)

select *
from ordered
where previous_dtm_run_to >= dtm_run_from
