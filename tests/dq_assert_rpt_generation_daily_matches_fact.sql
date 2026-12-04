-- The daily reporting table must neither drop nor duplicate generation:
-- per year, its total and row coverage must match the hourly fact.
with fact as (

    select
        extract('year' from dtm_power_generation) as num_year,
        coalesce(sum(val_power_generation), 0) as val_generation_mwh,
        count(*) as num_hours
    from {{ ref('fct_power_generation') }}
    group by 1

),

daily as (

    select
        num_year,
        coalesce(sum(val_generation_mwh), 0) as val_generation_mwh,
        sum(num_hours_reported) as num_hours
    from {{ ref('rpt_generation_daily') }}
    group by 1

)

select
    coalesce(fact.num_year, daily.num_year) as num_year,
    fact.val_generation_mwh as val_fact_mwh,
    daily.val_generation_mwh as val_daily_mwh,
    fact.num_hours as num_fact_hours,
    daily.num_hours as num_daily_hours
from fact
full outer join daily
    on fact.num_year = daily.num_year
where fact.num_hours is distinct from daily.num_hours
   or abs(coalesce(fact.val_generation_mwh, 0) - coalesce(daily.val_generation_mwh, 0)) > 0.001
