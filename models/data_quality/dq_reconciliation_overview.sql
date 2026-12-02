with reconciliation as (

    select *
    from {{ ref('dq_production_plants_reconciliation') }}

)

select
    dsc_plant_presence,
    count(*) as num_records,
    round(100 * count(*) / sum(count(*)) over (), 2) as pct_records
from reconciliation
group by dsc_plant_presence
