{#
    Snapshot of the latest published hour: every entity with a record at the
    global maximum timestamp. Entities that did not report at that exact hour
    are intentionally not included (this is not "latest value per entity").
#}
with generation as (

    select *
    from {{ ref('fct_power_generation') }}

),

latest_hour as (

    select max(dtm_power_generation) as dtm_power_generation
    from generation

)

select generation.*
from generation
inner join latest_hour
    on generation.dtm_power_generation = latest_hour.dtm_power_generation
