{#
    Grain: one current generation entity, plus one row per production plant not
    matched by any generation entity.

    Aggregated generation entities (plant clusters, small-plant / MMGD groups)
    are expected to have no counterpart in modalidade_usina and get their own
    presence category, so they are not counted as reconciliation failures.
#}
with generation_entities as (

    select *
    from {{ ref('dim_power_generation_information') }}
    where is_current

),

plants as (

    select *
    from {{ ref('dim_production_plants') }}

),

generation_side as (

    select
        generation_entities.cod_generation_entity_key,
        generation_entities.cod_plant_entity_key,
        coalesce(plants.dsc_plant_name, generation_entities.dsc_plant_name) as dsc_plant_name,
        generation_entities.id_ons_plant,
        generation_entities.id_aneel_generation_enterprise,
        plants.dsc_aneel_status,
        generation_entities.dsc_entity_category,
        generation_entities.dsc_plant_match_method,
        case
            when generation_entities.cod_plant_entity_key is not null
                then 'Both'
            when generation_entities.is_aggregated_entity
                then 'Only generation (aggregated entity, expected)'
            else 'Only generation'
        end as dsc_plant_presence
    from generation_entities
    left join plants
        on generation_entities.cod_plant_entity_key = plants.cod_plant_entity_key

),

plant_side as (

    select
        null as cod_generation_entity_key,
        plants.cod_plant_entity_key,
        plants.dsc_plant_name,
        plants.id_ons_plant,
        plants.id_aneel_generation_enterprise,
        plants.dsc_aneel_status,
        null as dsc_entity_category,
        null as dsc_plant_match_method,
        'Only plants' as dsc_plant_presence
    from plants
    where not exists (
        select 1
        from generation_entities
        where generation_entities.cod_plant_entity_key = plants.cod_plant_entity_key
    )

)

select * from generation_side
union all
select * from plant_side
