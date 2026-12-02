-- Version periods of the same generation entity must not overlap; otherwise a
-- fact row would match more than one dimension version.
with versions as (

    select *
    from {{ ref('dim_power_generation_information') }}

)

select
    earlier.cod_generation_entity_key,
    earlier.cod_generation_entity_version_key as earlier_version_key,
    later.cod_generation_entity_version_key as later_version_key
from versions as earlier
inner join versions as later
    on earlier.cod_generation_entity_key = later.cod_generation_entity_key
    and earlier.cod_generation_entity_version_key <> later.cod_generation_entity_version_key
    and earlier.dtm_valid_from <= later.dtm_valid_from
    and earlier.dtm_last_generation >= later.dtm_valid_from
