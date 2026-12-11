{#
    Grain: one generation entity that reported in the last 7 days of published
    data, with its last reported hour.

    Operational view of the latest data: generation and load factor of each
    entity at its last reported hour. Attributes are pre-joined; relate
    rpt_plant_locations on cod_generation_entity_key for maps.

    ONS publishes the latest day in parts (e.g. 243 of 692 entities first), so
    an entity's last reported hour can be earlier than the latest published
    hour: such entities are kept, with is_last_hour_reported = false and
    num_hours_behind > 0, instead of disappearing.

    Active, producing entities: is_last_hour_reported and is_generating.

    "Latest" is the latest hour published by ONS, not the wall clock.
#}
with generation as (

    select *
    from {{ ref('fct_power_generation') }}

),

latest as (

    select max(dtm_power_generation) as dtm_latest_hour
    from generation

),

-- Last reported hour of each entity active in the last 7 days
last_reported as (

    select
        generation.*,
        latest.dtm_latest_hour
    from generation
    cross join latest
    where generation.dtm_power_generation > latest.dtm_latest_hour - interval 7 day
    qualify row_number() over (
        partition by generation.cod_generation_entity_key
        order by generation.dtm_power_generation desc
    ) = 1

),

entities as (

    select *
    from {{ ref('dim_generation_entity') }}

),

plants as (

    select *
    from {{ ref('dim_production_plants') }}

),

stages as (

    select *
    from {{ ref('dim_generation_entity_operating_stage') }}

)

select

    -- Time
    last_reported.dtm_power_generation as dtm_last_reported_hour,
    last_reported.dtm_latest_hour,
    last_reported.dtm_power_generation = last_reported.dtm_latest_hour
        as is_last_hour_reported,
    date_diff('hour', last_reported.dtm_power_generation, last_reported.dtm_latest_hour)
        as num_hours_behind,

    -- Generation entity
    last_reported.cod_generation_entity_key,
    last_reported.cod_generation_entity_version_key,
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
    stages.dsc_operating_stage,
    stages.is_in_operation,

    -- Production plant
    entities.cod_plant_entity_key,
    plants.dsc_aneel_status,
    plants.val_authorized_power_mw_max as val_authorized_power_mw,

    -- Last reported hour
    last_reported.val_power_generation as val_generation_mw,
    coalesce(last_reported.val_power_generation > 0, false) as is_generating,
    last_reported.is_val_power_generation_missing as is_value_missing,
    last_reported.is_val_power_generation_negative as is_value_negative,
    case
        when plants.val_authorized_power_mw_max > 0
            then last_reported.val_power_generation / plants.val_authorized_power_mw_max
    end as val_load_factor

from last_reported
inner join entities
    on last_reported.cod_generation_entity_version_key
        = entities.cod_generation_entity_version_key
left join plants
    on entities.cod_plant_entity_key = plants.cod_plant_entity_key
left join stages
    on last_reported.cod_generation_entity_key = stages.cod_generation_entity_key
