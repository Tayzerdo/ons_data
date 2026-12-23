{#
    Grain: one run of hours of a generation entity within one source file, where
    a run is a stretch of consecutive hours with the same analytical attributes
    (gaps-and-islands inside each file).

    This is the heavy half of int_generation_entity_versions, kept incremental by
    source file like stg_power_generation: the window functions over ~88M hourly
    rows only run for files that are new or reloaded with a new ETag. Versions
    are then built from these runs (tens of thousands of rows) by merging
    consecutive runs with the same attributes across file boundaries.

    That merge is exact only if the hours of an entity in different files never
    overlap in time (monthly files): tests/dq_assert_generation_file_runs_do_not_overlap
    fails if that stops being true.

    Names keep the latest value within the run (arg_max), so the versions model
    can take the latest value of a version or entity from its runs.

    Changing the SQL below does not rewrite files already built: run
    `dbt build --full-refresh -s int_generation_entity_file_runs` after a logic change.
#}
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='source_file',
    on_schema_change='fail',
    post_hook="
        delete from {{ this }}
        where source_file not in (
            select distinct source_file from {{ ref('stg_power_generation') }}
        )
    "
) }}

with generation as (

    select
        cod_generation_entity_key,
        dtm_power_generation,
        id_ons_plant,
        id_aneel_generation_enterprise,
        dsc_plant_name,
        dsc_plant_type,
        dsc_fuel_type,
        cod_operational_modality,
        id_subsystem,
        dsc_subsystem_name,
        id_state,
        dsc_state_name,
        source_file,
        source_etag
    from {{ ref('stg_power_generation') }} as stg

    {% if is_incremental() %}
    where not exists (
        select 1
        from (select distinct source_file, source_etag from {{ this }}) as built
        where built.source_file = stg.source_file
          and built.source_etag is not distinct from stg.source_etag
    )
    {% endif %}

),

hashed as (

    select
        *,
        {{ dbt_utils.generate_surrogate_key([
            'id_ons_plant', 'id_aneel_generation_enterprise',
            'dsc_plant_type', 'dsc_fuel_type', 'cod_operational_modality',
            'id_subsystem', 'id_state'
        ]) }} as cod_attribute_hash
    from generation

),

flagged as (

    select
        *,
        case
            when cod_attribute_hash is distinct from lag(cod_attribute_hash) over (
                partition by cod_generation_entity_key, source_file
                order by dtm_power_generation
            )
                then 1
            else 0
        end as is_run_start
    from hashed

),

numbered as (

    select
        *,
        sum(is_run_start) over (
            partition by cod_generation_entity_key, source_file
            order by dtm_power_generation
            rows between unbounded preceding and current row
        ) as num_file_run
    from flagged

)

-- hashed attributes are constant within a run, min() just picks them
select
    cod_generation_entity_key,
    source_file,
    source_etag,
    num_file_run,
    min(cod_attribute_hash) as cod_attribute_hash,
    min(id_ons_plant) as id_ons_plant,
    min(id_aneel_generation_enterprise) as id_aneel_generation_enterprise,
    min(dsc_plant_type) as dsc_plant_type,
    min(dsc_fuel_type) as dsc_fuel_type,
    min(cod_operational_modality) as cod_operational_modality,
    min(id_subsystem) as id_subsystem,
    arg_max(dsc_subsystem_name, dtm_power_generation) as dsc_subsystem_name,
    min(id_state) as id_state,
    arg_max(dsc_state_name, dtm_power_generation) as dsc_state_name,
    arg_max(dsc_plant_name, dtm_power_generation) as dsc_plant_name,
    min(dtm_power_generation) as dtm_run_from,
    max(dtm_power_generation) as dtm_run_to
from numbered
group by cod_generation_entity_key, source_file, source_etag, num_file_run
