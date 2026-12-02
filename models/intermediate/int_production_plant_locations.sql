{{ config(tags=['plant_location']) }}

{#
    Grain: one production plant (cod_plant_entity_key).

    Plants are located by CEG in the optional location sources, in priority order:
      1. ANEEL SIGA (official registry of generation enterprises)
      2. EPE WebMap (existing plants before planned ones)
    Only points with a valid coordinate are candidates. For each plant the best
    candidate is chosen by source priority, then match method: the full CEG
    first, then the CEG core (6 digits + check digit), which tolerates
    differences in the type/source prefix or version suffix between ONS and the
    source. A core match is only accepted when the core points to a single CEG
    in that source.

    Plants without a candidate keep NULL coordinates and are located by state
    (dsc_location_precision = 'State'). A source that was not loaded is empty
    (macro optional_source), so this model always builds.
#}
with plants as (

    select
        cod_plant_entity_key,
        id_aneel_generation_enterprise,
        regexp_extract(id_aneel_generation_enterprise, '([0-9]{6}-[0-9])', 1) as id_aneel_ceg_core,
        id_state
    from {{ ref('int_production_plants') }}

),

siga as (

    select
        'ANEEL SIGA' as dsc_location_source,
        1 as num_source_priority,
        1 as num_point_priority,
        id_aneel_generation_enterprise,
        id_aneel_ceg_core,
        val_latitude,
        val_longitude,
        dsc_municipalities,
        dsc_aneel_plant_phase as dsc_plant_phase,
        id_state as id_source_state
    from {{ ref('stg_aneel_generation_enterprises') }}
    where is_valid_coordinate
        and id_aneel_generation_enterprise is not null

),

epe as (

    select
        'EPE WebMap' as dsc_location_source,
        2 as num_source_priority,
        case dsc_status when 'Existing' then 1 else 2 end as num_point_priority,
        id_aneel_generation_enterprise,
        id_aneel_ceg_core,
        val_latitude,
        val_longitude,
        null::varchar as dsc_municipalities,
        dsc_status as dsc_plant_phase,
        null::varchar as id_source_state
    from {{ ref('stg_epe_power_plants') }}
    where is_valid_coordinate
        and id_aneel_generation_enterprise is not null

),

-- One point per source and CEG.
points as (

    select *
    from (
        select * from siga
        union all
        select * from epe
    )
    qualify row_number() over (
        partition by dsc_location_source, id_aneel_generation_enterprise
        order by num_point_priority, val_latitude, val_longitude
    ) = 1

),

-- A core is usable only when it identifies a single CEG within the source.
points_with_unique_core as (

    select *
    from points
    where id_aneel_ceg_core <> ''
    qualify count(*) over (partition by dsc_location_source, id_aneel_ceg_core) = 1

),

candidates as (

    select
        plants.cod_plant_entity_key,
        'CEG' as dsc_location_match_method,
        1 as num_match_priority,
        points.*
    from plants
    inner join points
        on plants.id_aneel_generation_enterprise = points.id_aneel_generation_enterprise

    union all

    select
        plants.cod_plant_entity_key,
        'CEG core' as dsc_location_match_method,
        2 as num_match_priority,
        points_with_unique_core.*
    from plants
    inner join points_with_unique_core
        on plants.id_aneel_ceg_core = points_with_unique_core.id_aneel_ceg_core
        and plants.id_aneel_generation_enterprise
            <> points_with_unique_core.id_aneel_generation_enterprise

),

best as (

    select *
    from candidates
    qualify row_number() over (
        partition by cod_plant_entity_key
        order by num_source_priority, num_match_priority
    ) = 1

)

select
    plants.cod_plant_entity_key,
    best.val_latitude,
    best.val_longitude,
    case when best.cod_plant_entity_key is not null then 'Coordinate' else 'State' end
        as dsc_location_precision,
    coalesce(best.dsc_location_source, 'Not located') as dsc_location_source,
    coalesce(best.dsc_location_match_method, 'Not matched') as dsc_location_match_method,
    best.id_aneel_generation_enterprise as id_location_ceg,
    best.dsc_municipalities,
    best.dsc_plant_phase,
    coalesce(best.id_source_state <> plants.id_state, false) as has_state_mismatch
from plants
left join best
    on plants.cod_plant_entity_key = best.cod_plant_entity_key
