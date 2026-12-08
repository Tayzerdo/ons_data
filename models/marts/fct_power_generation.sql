{#
    Grain: one generation entity per hour.
    Each row points to the dimension version valid at that hour. Version periods
    do not overlap and cover every generation hour, so the join neither drops nor
    duplicates rows (tested with equal_rowcount against staging).

    val_authorized_power_mw is the current authorized power of the matched
    production plant (plant attributes are type 1): the capacity behind the
    capacity_factor metric. NULL for aggregated entities and unmatched plants.
#}
with generation as (

    select *
    from {{ ref('stg_power_generation') }}

),

versions as (

    select
        cod_generation_entity_version_key,
        cod_generation_entity_key,
        cod_plant_entity_key,
        dtm_valid_from,
        dtm_last_generation
    from {{ ref('dim_generation_entity') }}

),

plants as (

    select
        cod_plant_entity_key,
        val_authorized_power_mw_max
    from {{ ref('dim_production_plants') }}

)

select
    generation.dtm_power_generation,
    versions.cod_generation_entity_version_key,
    generation.cod_generation_entity_key,
    generation.val_power_generation,
    generation.is_val_power_generation_missing,
    generation.is_val_power_generation_negative,
    plants.val_authorized_power_mw_max as val_authorized_power_mw
from generation
inner join versions
    on generation.cod_generation_entity_key = versions.cod_generation_entity_key
    and generation.dtm_power_generation
        between versions.dtm_valid_from and versions.dtm_last_generation
left join plants
    on versions.cod_plant_entity_key = plants.cod_plant_entity_key
