{{ config(materialized="table") }}

{#
    Grain: one version of a generation entity (SCD type 2).

    A new version starts whenever an analytical attribute (ONS id, CEG, plant
    type, fuel, operational modality, subsystem id, state id) differs from the
    previous hour of the same entity (gaps-and-islands). Unlike a GROUP BY on
    the attributes, a change A -> B -> A produces three versions, so version
    periods never overlap.

    Built from int_generation_entity_file_runs (runs of unchanged attributes
    within each source file, built incrementally) instead of the hourly rows:
    consecutive runs of an entity are merged when their attributes are equal,
    which joins a version that spans several monthly files. Within a file,
    consecutive runs always differ, so the result is the same as running
    gaps-and-islands over every hour.

    Names are labels, not analytical attributes, and are type 1:
    - the plant name is the entity's latest name on every version (ONS renames
      plants often, e.g. 'jorge lacerda iv' -> 'jorge lacerda c' ->
      'u.jlacerda c': 271 of 279 former version changes were renames only);
    - subsystem and state names keep the latest name within each version
      (ONS republished them differently for single months, e.g. 'SME SUDESTE').
#}
with runs as (

    select *
    from {{ ref('int_generation_entity_file_runs') }}

),

flagged as (

    select
        *,
        case
            when cod_attribute_hash is distinct from lag(cod_attribute_hash) over (
                partition by cod_generation_entity_key
                order by dtm_run_from
            )
                then 1
            else 0
        end as is_version_start
    from runs

),

numbered as (

    select
        *,
        sum(is_version_start) over (
            partition by cod_generation_entity_key
            order by dtm_run_from
            rows between unbounded preceding and current row
        ) as num_version
    from flagged

),

versions as (

    -- hashed attributes are constant within a version, min() just picks them;
    -- the latest name of a version is the name of its latest run
    select
        cod_generation_entity_key,
        num_version,
        min(id_ons_plant) as id_ons_plant,
        min(id_aneel_generation_enterprise) as id_aneel_generation_enterprise,
        min(dsc_plant_type) as dsc_plant_type,
        min(dsc_fuel_type) as dsc_fuel_type,
        min(cod_operational_modality) as cod_operational_modality,
        min(id_subsystem) as id_subsystem,
        arg_max(dsc_subsystem_name, dtm_run_to) as dsc_subsystem_name,
        min(id_state) as id_state,
        arg_max(dsc_state_name, dtm_run_to) as dsc_state_name,
        min(dtm_run_from) as dtm_valid_from,
        max(dtm_run_to) as dtm_last_generation
    from numbered
    group by cod_generation_entity_key, num_version

),

-- Type 1: the latest plant name of each entity, shown on all its versions
latest_names as (

    select
        cod_generation_entity_key,
        arg_max(dsc_plant_name, dtm_run_to) as dsc_plant_name
    from runs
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
