{#
    Grain: one generation entity that could be matched to a production plant.

    The two ONS datasets cannot be fully reconciled by design: the generation
    dataset also publishes aggregated entities (plant clusters, small-plant and
    MMGD groups) that do not exist plant-by-plant in modalidade_usina. For
    individual plants, the best available match is chosen in this order:
      1. ONS id and CEG
      2. CEG only
      3. ONS id only
    num_plant_candidates > 1 means the chosen level matched several plants.
#}
with entities as (

    select
        cod_generation_entity_key,
        id_ons_plant,
        id_aneel_generation_enterprise
    from {{ ref('int_generation_entity_versions') }}
    where is_current

),

plants as (

    select
        cod_plant_entity_key,
        id_ons_plant,
        id_aneel_generation_enterprise
    from {{ ref('int_production_plants') }}

),

candidates as (

    select
        entities.cod_generation_entity_key,
        plants.cod_plant_entity_key,
        case
            when entities.id_ons_plant = plants.id_ons_plant
             and entities.id_aneel_generation_enterprise = plants.id_aneel_generation_enterprise
                then 1
            when entities.id_aneel_generation_enterprise = plants.id_aneel_generation_enterprise
                then 2
            else 3
        end as num_match_priority
    from entities
    inner join plants
        on entities.id_aneel_generation_enterprise = plants.id_aneel_generation_enterprise
        or entities.id_ons_plant = plants.id_ons_plant

),

ranked as (

    select
        *,
        count(*) over (
            partition by cod_generation_entity_key, num_match_priority
        ) as num_plant_candidates,
        row_number() over (
            partition by cod_generation_entity_key
            order by num_match_priority, cod_plant_entity_key
        ) as num_rank
    from candidates

)

select
    cod_generation_entity_key,
    cod_plant_entity_key,
    case num_match_priority
        when 1 then 'ONS id and CEG'
        when 2 then 'CEG'
        when 3 then 'ONS id'
    end as dsc_plant_match_method,
    num_plant_candidates
from ranked
where num_rank = 1
