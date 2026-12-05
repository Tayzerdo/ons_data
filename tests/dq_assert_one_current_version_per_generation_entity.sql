with versions as (

    select *
    from {{ ref('dim_generation_entity') }}

)

select
    cod_generation_entity_key,
    count_if(is_current) as num_current_versions
from versions
group by cod_generation_entity_key
having count_if(is_current) <> 1
