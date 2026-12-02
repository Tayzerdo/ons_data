-- fct_power_generation_current must contain exactly one hour: the latest one
-- of the full fact table.
with current_snapshot as (

    select
        max(dtm_power_generation) as dtm_max,
        count(distinct dtm_power_generation) as num_hours
    from {{ ref('fct_power_generation_current') }}

),

full_fact as (

    select max(dtm_power_generation) as dtm_max
    from {{ ref('fct_power_generation') }}

)

select current_snapshot.dtm_max
from current_snapshot
cross join full_fact
where current_snapshot.dtm_max is distinct from full_fact.dtm_max
   or current_snapshot.num_hours <> 1
   or full_fact.dtm_max is null
