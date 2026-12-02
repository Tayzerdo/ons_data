-- Rows that carry an ONS id and/or a CEG must be unique per hour for that id
-- pair: otherwise the plant name would be needed to tell entities apart.
with generation as (

    select *
    from {{ ref('stg_power_generation') }}

)

select
    id_ons_plant,
    id_aneel_generation_enterprise,
    dtm_power_generation,
    count(*) as num_records
from generation
where id_ons_plant is not null
   or id_aneel_generation_enterprise is not null
group by all
having count(*) > 1
