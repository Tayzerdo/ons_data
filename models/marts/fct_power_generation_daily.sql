{#
    Grain: one generation entity per day.

    Daily aggregation of fct_power_generation, the single definition of
    "daily generation" (used by rpt_generation_daily).

    cod_generation_entity_version_key is the version valid at the last reported
    hour of the day (a version change within a day is rare). Days are Brasília
    local time, like the source.

    is_current_day marks the day of the latest published hour: usually a
    partial day (check num_hours_reported), the one operations follows.
#}
with generation as (

    select *
    from {{ ref('fct_power_generation') }}

),

latest as (

    select cast(max(dtm_power_generation) as date) as dte_latest_date
    from generation

)

select
    generation.cod_generation_entity_key,
    cast(generation.dtm_power_generation as date) as dte_date,
    arg_max(cod_generation_entity_version_key, dtm_power_generation)
        as cod_generation_entity_version_key,
    sum(val_power_generation) as val_generation_mwh,
    avg(val_power_generation) as val_avg_generation_mw,
    max(val_power_generation) as val_max_generation_mw,
    count(*) as num_hours_reported,
    count(val_power_generation) as num_hours_with_value,
    count_if(is_val_power_generation_missing) as num_hours_missing,
    count_if(is_val_power_generation_negative) as num_hours_negative,
    cast(generation.dtm_power_generation as date) = any_value(latest.dte_latest_date)
        as is_current_day
from generation
cross join latest
group by generation.cod_generation_entity_key, cast(generation.dtm_power_generation as date)
