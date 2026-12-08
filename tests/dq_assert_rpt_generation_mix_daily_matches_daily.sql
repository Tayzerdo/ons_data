-- The daily generation mix must neither drop nor duplicate generation:
-- per year, its totals must match rpt_generation_daily.
with daily as (

    select
        num_year,
        coalesce(sum(val_generation_mwh), 0) as val_generation_mwh,
        sum(num_hours_reported) as num_hours,
        count(*) as num_entity_days
    from {{ ref('rpt_generation_daily') }}
    group by 1

),

mix as (

    select
        num_year,
        coalesce(sum(val_generation_mwh), 0) as val_generation_mwh,
        sum(num_hours_reported) as num_hours,
        sum(num_generation_entities) as num_entity_days
    from {{ ref('rpt_generation_mix_daily') }}
    group by 1

)

select
    coalesce(daily.num_year, mix.num_year) as num_year,
    daily.val_generation_mwh as val_daily_mwh,
    mix.val_generation_mwh as val_mix_mwh,
    daily.num_hours as num_daily_hours,
    mix.num_hours as num_mix_hours
from daily
full outer join mix
    on daily.num_year = mix.num_year
where daily.num_hours is distinct from mix.num_hours
   or daily.num_entity_days is distinct from mix.num_entity_days
   or abs(coalesce(daily.val_generation_mwh, 0) - coalesce(mix.val_generation_mwh, 0)) > 0.001
