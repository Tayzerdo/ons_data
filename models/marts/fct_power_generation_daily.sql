{#
    Grain: one generation entity per day.

    Daily aggregation of fct_power_generation, shared by the reporting table
    (rpt_generation_daily) and the ML features (ml_generation_daily_features),
    so "daily generation" has a single definition.

    cod_generation_entity_version_key is the version valid at the last reported
    hour of the day (a version change within a day is rare). Days are Brasília
    local time, like the source.
#}
select
    cod_generation_entity_key,
    cast(dtm_power_generation as date) as dte_date,
    arg_max(cod_generation_entity_version_key, dtm_power_generation)
        as cod_generation_entity_version_key,
    sum(val_power_generation) as val_generation_mwh,
    avg(val_power_generation) as val_avg_generation_mw,
    max(val_power_generation) as val_max_generation_mw,
    count(*) as num_hours_reported,
    count(val_power_generation) as num_hours_with_value,
    count_if(is_val_power_generation_missing) as num_hours_missing,
    count_if(is_val_power_generation_negative) as num_hours_negative
from {{ ref('fct_power_generation') }}
group by cod_generation_entity_key, cast(dtm_power_generation as date)
