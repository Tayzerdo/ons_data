{#
    Grain: one generation entity per day.

    Wide, pre-joined table for BI tools (Tableau): every attribute needed to
    slice daily generation is on the row, so no joins are required. For other
    granularities or custom metrics use the star schema or the semantic layer
    (models/semantic).

    - Attributes come from the dimension version valid at the last reported
      hour of the day (a version change within a day is rare).
    - Plant attributes (ANEEL status, authorized power) are current values from
      dim_production_plants, not historical ones.
    - Plant coordinates are not included: dim_production_plant_locations is
      optional. Join it on cod_plant_entity_key for point maps, or map by state.
#}
with generation as (

    select *
    from {{ ref('fct_power_generation') }}

),

daily as (

    select
        cod_generation_entity_key,
        cast(dtm_power_generation as date) as dte_date,
        arg_max(cod_generation_entity_version_key, dtm_power_generation)
            as cod_generation_entity_version_key,
        sum(val_power_generation) as val_generation_mwh,
        avg(val_power_generation) as val_avg_generation_mw,
        max(val_power_generation) as val_max_generation_mw,
        count(*) as num_hours_reported,
        count(val_power_generation) as num_hours_with_value,
        count_if(is_val_power_generation_missing) as num_hours_missing,
        count_if(is_val_power_generation_negative) as num_hours_negative
    from generation
    group by cod_generation_entity_key, cast(dtm_power_generation as date)

),

entities as (

    select *
    from {{ ref('dim_power_generation_information') }}

),

plants as (

    select *
    from {{ ref('dim_production_plants') }}

)

select

    -- Date
    daily.dte_date,
    cast(date_trunc('week', daily.dte_date) as date) as dte_week,
    cast(date_trunc('month', daily.dte_date) as date) as dte_month,
    extract('year' from daily.dte_date) as num_year,
    extract('month' from daily.dte_date) as num_month,
    extract('week' from daily.dte_date) as num_week,
    extract('isodow' from daily.dte_date) in (6, 7) as is_weekend,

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
inner join entities
    on daily.cod_generation_entity_version_key = entities.cod_generation_entity_version_key
left join plants
    on entities.cod_plant_entity_key = plants.cod_plant_entity_key
