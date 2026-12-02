{#
    Grain: one generation entity per hour.
    Each row points to the dimension version valid at that hour. Version periods
    do not overlap and cover every generation hour, so the join neither drops nor
    duplicates rows (tested with equal_rowcount against staging).
#}
with generation as (

    select *
    from {{ ref('stg_power_generation') }}

),

versions as (

    select
        cod_generation_entity_version_key,
        cod_generation_entity_key,
        dtm_valid_from,
        dtm_last_generation
    from {{ ref('dim_power_generation_information') }}

)

select
    generation.dtm_power_generation,
    versions.cod_generation_entity_version_key,
    generation.cod_generation_entity_key,
    generation.val_power_generation,
    generation.is_val_power_generation_missing,
    generation.is_val_power_generation_negative
from generation
inner join versions
    on generation.cod_generation_entity_key = versions.cod_generation_entity_key
    and generation.dtm_power_generation
        between versions.dtm_valid_from and versions.dtm_last_generation
