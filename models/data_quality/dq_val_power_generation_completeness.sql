{#
    Hours where less than 95% of the reported entities have a numeric
    generation value (the source dictionary states val_geracao is never null).
#}
with generation as (

    select *
    from {{ ref('stg_power_generation') }}

)

select
    dtm_power_generation,
    count(*) as num_records,
    count_if(is_val_power_generation_missing) as num_val_missing,
    count_if(not is_val_power_generation_missing) as num_val_present,
    count_if(not is_val_power_generation_missing) / count(*) as pct_completeness
from generation
group by dtm_power_generation
having pct_completeness < 0.95
