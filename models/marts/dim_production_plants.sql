{#
    Grain: one production plant (cod_plant_entity_key), the full registry of
    modalidade_usina.

    Most plants have no generation series of their own: ONS reports small
    Tipo II-C and Tipo III plants only inside aggregated entities (clusters,
    small-plant groups) and does not publish which plants belong to which
    group. has_generation_data marks the plants matched to a generation entity.
#}
with plants as (

    select *
    from {{ ref('int_production_plants') }}

),

matched_plants as (

    select distinct cod_plant_entity_key
    from {{ ref('int_generation_entity_plant_match') }}

)

select
    plants.*,
    matched_plants.cod_plant_entity_key is not null as has_generation_data
from plants
left join matched_plants
    on plants.cod_plant_entity_key = matched_plants.cod_plant_entity_key
