{#- A view (reporting is otherwise tables): no dashboard or exposure reads it, a full
    read takes under a second, and a table copy took ~180 MiB of disk. -#}
{{ config(materialized='view') }}

{#
    Grain: one generation entity per day.

    Wide, pre-joined table for BI tools and analysts: every attribute needed to
    slice daily generation is on the row, so no joins are required. For other
    granularities or custom metrics use the star schema or the semantic layer
    (models/semantic).

    - Daily measures come from fct_power_generation_daily; attributes from the
      dimension version valid at the last reported hour of the day.
    - Plant attributes (ANEEL status, authorized power) are current values from
      dim_production_plants, not historical ones.
    - Plant coordinates are not included: dim_production_plant_locations is
      optional. Join it on cod_plant_entity_key for point maps, or map by state.
#}
with daily as (

    select *
    from {{ ref('fct_power_generation_daily') }}

),

calendar as (

    select *
    from {{ ref('dim_date') }}

),

entities as (

    select *
    from {{ ref('dim_generation_entity') }}

),

plants as (

    select *
    from {{ ref('dim_production_plants') }}

)

select

    -- Date (from dim_date)
    daily.dte_date,
    calendar.dte_week,
    calendar.dte_month,
    calendar.num_year,
    calendar.num_month,
    calendar.num_iso_week as num_week,
    calendar.is_weekend,

    -- Generation entity
    daily.cod_generation_entity_key,
    daily.cod_generation_entity_version_key,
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

    -- Production plant (individual plants matched to modalidade_usina)
    entities.cod_plant_entity_key,
    plants.dsc_aneel_status,
    plants.val_authorized_power_mw_max as val_authorized_power_mw,

    -- Measures
    daily.val_generation_mwh,
    daily.val_avg_generation_mw,
    daily.val_max_generation_mw,
    case
        when plants.val_authorized_power_mw_max > 0 and daily.num_hours_with_value > 0
            then daily.val_generation_mwh
                / (plants.val_authorized_power_mw_max * daily.num_hours_with_value)
    end as val_capacity_factor,
    daily.num_hours_reported,
    daily.num_hours_with_value,
    daily.num_hours_missing,
    daily.num_hours_negative

from daily
inner join calendar
    on daily.dte_date = calendar.dte_date
inner join entities
    on daily.cod_generation_entity_version_key = entities.cod_generation_entity_version_key
left join plants
    on entities.cod_plant_entity_key = plants.cod_plant_entity_key
