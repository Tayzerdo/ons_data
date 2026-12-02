with reconciliation as (

    select *
    from {{ ref('dq_production_plants_reconciliation') }}

)

select
    dsc_plant_presence,
    count(*) as num_records,
    count_if(id_ons_plant is null) as num_id_ons_missing,
    round(100 * count_if(id_ons_plant is null) / count(*), 2) as pct_id_ons_missing,
    count_if(id_aneel_generation_enterprise is null) as num_id_aneel_missing,
    round(100 * count_if(id_aneel_generation_enterprise is null) / count(*), 2)
        as pct_id_aneel_missing
from reconciliation
group by dsc_plant_presence
