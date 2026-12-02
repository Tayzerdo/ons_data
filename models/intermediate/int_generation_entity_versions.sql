{{ config(materialized="table") }}

{#
    Grain: one version of a generation entity (SCD type 2).

    A new version starts whenever any descriptive attribute differs from the
    previous hour of the same entity (gaps-and-islands). Unlike a GROUP BY on
    the attributes, a change A -> B -> A produces three versions, so version
    periods never overlap.

    Subsystem and state are versioned by their ids only: their names are labels
    that ONS republished differently for a single month (e.g. 'SME SUDESTE' in
    May/2026 only) without any real change. Each version keeps the latest name.
#}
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
        dsc_state_name
    from {{ ref('stg_power_generation') }}

),

hashed as (

    select
        *,
        {{ dbt_utils.generate_surrogate_key([
            'id_ons_plant', 'id_aneel_generation_enterprise', 'dsc_plant_name',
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
                partition by cod_generation_entity_key
                order by dtm_power_generation
            )
                then 1
            else 0
        end as is_version_start
    from hashed

),

numbered as (

    select
        *,
        sum(is_version_start) over (
            partition by cod_generation_entity_key
            order by dtm_power_generation
            rows between unbounded preceding and current row
        ) as num_version
    from flagged

),

versions as (

    -- hashed attributes are constant within a version, min() just picks them
    select
        cod_generation_entity_key,
        num_version,
        min(id_ons_plant) as id_ons_plant,
        min(id_aneel_generation_enterprise) as id_aneel_generation_enterprise,
        min(dsc_plant_name) as dsc_plant_name,
        min(dsc_plant_type) as dsc_plant_type,
        min(dsc_fuel_type) as dsc_fuel_type,
        min(cod_operational_modality) as cod_operational_modality,
        min(id_subsystem) as id_subsystem,
        arg_max(dsc_subsystem_name, dtm_power_generation) as dsc_subsystem_name,
        min(id_state) as id_state,
        arg_max(dsc_state_name, dtm_power_generation) as dsc_state_name,
        min(dtm_power_generation) as dtm_valid_from,
        max(dtm_power_generation) as dtm_last_generation
    from numbered
    group by cod_generation_entity_key, num_version

)

select
    {{ dbt_utils.generate_surrogate_key(['cod_generation_entity_key', 'dtm_valid_from']) }}
        as cod_generation_entity_version_key,
    *,
    -- exclusive upper bound: start of the next version (NULL for the current one)
    lead(dtm_valid_from) over (
        partition by cod_generation_entity_key
        order by num_version
    ) as dtm_valid_to,
    num_version = max(num_version) over (
        partition by cod_generation_entity_key
    ) as is_current
from versions
