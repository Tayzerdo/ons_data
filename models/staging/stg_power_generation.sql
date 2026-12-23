{#
    Incremental by source file (staging is otherwise views). Rebuilding the whole
    source deduplicates ~88M rows in one aggregation, which spills tens of GB to
    disk; ingestion only ever replaces whole files, so only those are rebuilt.

    Per-file rebuilds give the same result as a full rebuild: every column is
    derived from its own row, and source_file and source_etag are part of the
    deduplication key, so rows are never merged across files.

    - A file is rebuilt when its (source_file, source_etag) pair is not in this
      table yet, i.e. it is new or ingestion reloaded it with a new ETag.
    - delete+insert on source_file replaces every row of a rebuilt file.
    - The post-hook drops files that are no longer in raw, so this table always
      matches the full rebuild of raw.

    Changing the SQL below does not rewrite files already built: run
    `dbt build --full-refresh -s stg_power_generation` after a logic change.
    on_schema_change='fail' stops a column change from passing silently.
#}
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='source_file',
    on_schema_change='fail',
    post_hook="
        delete from {{ this }}
        where source_file not in (
            select distinct source_file from {{ source('ons_raw', 'generation') }}
        )
    "
) }}

with source as (

    select *
    from {{ source('ons_raw', 'generation') }} as raw_generation

    {% if is_incremental() %}
    where not exists (
        select 1
        from (select distinct source_file, source_etag from {{ this }}) as built
        where built.source_file = raw_generation.source_file
          and built.source_etag is not distinct from raw_generation.source_etag
    )
    {% endif %}

),

renamed as (

    select
        cast(din_instante as timestamp) as dtm_power_generation,
        {{ clean_id('id_ons') }} as id_ons_plant,
        {{ clean_id('ceg') }} as id_aneel_generation_enterprise,
        lower(trim(nom_usina)) as dsc_plant_name,
        trim(nom_tipousina) as dsc_plant_type,
        trim(nom_tipocombustivel) as dsc_fuel_type,
        nullif(trim(cod_modalidadeoperacao), '') as cod_operational_modality,
        trim(id_subsistema) as id_subsystem,
        trim(nom_subsistema) as dsc_subsystem_name,
        trim(id_estado) as id_state,
        trim(nom_estado) as dsc_state_name,

        -- Source value kept as published; the numeric value is NULL when the
        -- source is empty. The dictionary says val_geracao is never null and never
        -- negative: both cases are preserved and flagged, not removed.
        val_geracao as val_power_generation_raw,
        try_cast(nullif(trim(val_geracao), '') as double) as val_power_generation,

        source_file,
        source_etag

    from source

),

deduplicated as (

    -- ONS occasionally publishes the same row twice in a file (e.g. plant
    -- RJUSSC in the November and December 2026 files). Fully identical rows
    -- carry no extra information: they are kept once, and num_source_rows
    -- records how many copies the source had. Rows that share entity and hour
    -- but differ in any value are not merged: the uniqueness tests fail on them.
    select
        *,
        count(*) as num_source_rows
    from renamed
    group by all

)

select
    {{ entity_key('id_ons_plant', 'id_aneel_generation_enterprise', 'dsc_plant_name') }}
        as cod_generation_entity_key,
    *,
    val_power_generation is null as is_val_power_generation_missing,
    coalesce(val_power_generation < 0, false) as is_val_power_generation_negative,
    num_source_rows > 1 as is_source_duplicate
from deduplicated
