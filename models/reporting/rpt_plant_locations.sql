{{ config(tags=['plant_location']) }}

{#
    Grain: one generation entity (its current version).

    Location dimension for maps: relate it to rpt_generation_daily and
    rpt_generation_current on cod_generation_entity_key. Generation entities
    are used (not production plants) so every generation row has a place:
    - individual plants matched to a located production plant get its
      coordinates (ANEEL SIGA or EPE WebMap);
    - other entities, including aggregated groups (plant clusters, small
      plants, MMGD) that have no single plant, are placed by state.
    Part of the optional location chain (tag plant_location).
#}
with entities as (

    select *
    from {{ ref('dim_generation_entity') }}
    where is_current

),

history as (

    select
        cod_generation_entity_key,
        min(dtm_valid_from) as dtm_first_generation,
        max(dtm_last_generation) as dtm_last_generation
    from {{ ref('dim_generation_entity') }}
    group by cod_generation_entity_key

),

plants as (

    select *
    from {{ ref('dim_production_plants') }}

),

locations as (

    select *
    from {{ ref('dim_production_plant_locations') }}

),

stages as (

    select *
    from {{ ref('dim_generation_entity_operating_stage') }}

)

select

    -- Generation entity (current version)
    entities.cod_generation_entity_key,
    entities.dsc_plant_name,
    entities.dsc_plant_type,
    entities.dsc_fuel_type,
    entities.cod_operational_modality,
    entities.dsc_entity_category,
    entities.is_aggregated_entity,
    entities.is_forecast,
    entities.id_subsystem,
    entities.dsc_subsystem_name,
    entities.id_state,
    entities.dsc_state_name,
    entities.is_last_hour_reported,

    -- Production plant
    entities.cod_plant_entity_key,
    plants.dsc_aneel_status,
    plants.val_authorized_power_mw_max as val_authorized_power_mw,

    -- Location
    locations.val_latitude,
    locations.val_longitude,
    case
        when locations.val_latitude is not null then 'Coordinate'
        else 'State'
    end as dsc_location_precision,
    locations.dsc_location_source,
    locations.dsc_municipalities,
    locations.dsc_plant_phase,
    coalesce(locations.has_state_mismatch, false) as has_state_mismatch,
    -- The location source still lists the plant as planned, but it generates
    -- (the source lags): trust the operating stage
    coalesce(
        locations.dsc_plant_phase = 'Planned' and stages.dte_first_generation is not null,
        false
    ) as has_planned_phase_but_generates,

    -- Activity
    history.dtm_first_generation,
    history.dtm_last_generation,
    stages.dsc_operating_stage,
    stages.is_in_operation

from entities
inner join history
    on entities.cod_generation_entity_key = history.cod_generation_entity_key
left join plants
    on entities.cod_plant_entity_key = plants.cod_plant_entity_key
left join locations
    on entities.cod_plant_entity_key = locations.cod_plant_entity_key
left join stages
    on entities.cod_generation_entity_key = stages.cod_generation_entity_key
