{#
    Materialized as a table (staging is otherwise views): deduplication scans
    the whole source once per build, instead of once per downstream model and test.
#}
{{ config(materialized='table') }}

with source as (

    select *
    from {{ source('ons_raw', 'generation') }}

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
