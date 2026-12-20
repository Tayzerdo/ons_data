{{ config(tags=['plant_location']) }}

{#
    Grain: one generation entity of rpt_generation_current (reported in the
    last 7 days of published data), at its last reported hour.

    The current generation on a map: rpt_generation_current with a point for
    every entity. Plants matched to a located production plant get its
    coordinate; the others (aggregated groups, unlocated plants) get the center
    of their state (seed brazil_state_centroids), flagged by
    dsc_location_precision. Feeds the Grafana generation dashboard (copied to
    Postgres by pipeline/monitoring_sync.py). Part of the optional location
    chain (tag plant_location).
#}
with current_generation as (

    select *
    from {{ ref('rpt_generation_current') }}

),

locations as (

    select
        cod_generation_entity_key,
        val_latitude,
        val_longitude
    from {{ ref('rpt_plant_locations') }}

),

state_centroids as (

    select *
    from {{ ref('brazil_state_centroids') }}

)

select

    -- Time
    current_generation.dtm_last_reported_hour,
    current_generation.dtm_latest_hour,
    current_generation.is_last_hour_reported,
    current_generation.num_hours_behind,

    -- Generation entity
    current_generation.cod_generation_entity_key,
    current_generation.dsc_plant_name,
    current_generation.dsc_plant_type,
    current_generation.dsc_fuel_type,
    current_generation.dsc_entity_category,
    current_generation.is_aggregated_entity,
    current_generation.dsc_subsystem_name,
    current_generation.id_state,
    current_generation.dsc_operating_stage,
    current_generation.is_in_operation,

    -- Generation at the last reported hour
    current_generation.val_generation_mw,
    current_generation.val_authorized_power_mw,
    current_generation.val_load_factor,
    current_generation.is_generating,

    -- Map point
    coalesce(locations.val_latitude, state_centroids.val_latitude) as val_latitude,
    coalesce(locations.val_longitude, state_centroids.val_longitude) as val_longitude,
    case
        when locations.val_latitude is not null then 'Coordinate'
        else 'State'
    end as dsc_location_precision

from current_generation
left join locations
    on current_generation.cod_generation_entity_key = locations.cod_generation_entity_key
left join state_centroids
    on current_generation.id_state = state_centroids.id_state
