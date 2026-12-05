{{ config(materialized="table") }}

{#
    Grain: one version of a generation entity (SCD type 2).

    A new version starts whenever an analytical attribute (ONS id, CEG, plant
    type, fuel, operational modality, subsystem id, state id) differs from the
    previous hour of the same entity (gaps-and-islands). Unlike a GROUP BY on
    the attributes, a change A -> B -> A produces three versions, so version
    periods never overlap.

    Names are labels, not analytical attributes, and are type 1:
    - the plant name is the entity's latest name on every version (ONS renames
      plants often, e.g. 'jorge lacerda iv' -> 'jorge lacerda c' ->
      'u.jlacerda c': 271 of 279 former version changes were renames only);
    - subsystem and state names keep the latest name within each version
      (ONS republished them differently for single months, e.g. 'SME SUDESTE').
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

),

-- Type 1: the latest plant name of each entity, shown on all its versions
latest_names as (

    select
        cod_generation_entity_key,
        arg_max(dsc_plant_name, dtm_power_generation) as dsc_plant_name
    from generation
    group by cod_generation_entity_key

)

select
    {{ dbt_utils.generate_surrogate_key(['versions.cod_generation_entity_key', 'versions.dtm_valid_from']) }}
        as cod_generation_entity_version_key,
    versions.*,
    latest_names.dsc_plant_name,
    -- exclusive upper bound: start of the next version (NULL for the current one)
    lead(versions.dtm_valid_from) over (
        partition by versions.cod_generation_entity_key
        order by versions.num_version
    ) as dtm_valid_to,
    versions.num_version = max(versions.num_version) over (
        partition by versions.cod_generation_entity_key
    ) as is_current
from versions
inner join latest_names
    on versions.cod_generation_entity_key = latest_names.cod_generation_entity_key
