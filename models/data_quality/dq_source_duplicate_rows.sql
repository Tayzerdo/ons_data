{#
    Grain: one source file and generation entity with exact duplicate rows.
    ONS sometimes publishes the same row twice; stg_power_generation keeps it
    once. This view shows what was removed, so the issue is visible until ONS
    republishes the file (the incremental load then replaces its rows).
#}
select
    source_file,
    source_etag,
    cod_generation_entity_key,
    min(dtm_power_generation) as dtm_first_duplicate,
    max(dtm_power_generation) as dtm_last_duplicate,
    count(*) as num_duplicated_hours,
    sum(num_source_rows - 1) as num_removed_rows
from {{ ref('stg_power_generation') }}
where is_source_duplicate
group by source_file, source_etag, cod_generation_entity_key
order by source_file desc, cod_generation_entity_key
