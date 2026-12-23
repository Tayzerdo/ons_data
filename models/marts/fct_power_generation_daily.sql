{#
    Grain: one generation entity per day.

    Daily aggregation of fct_power_generation, the single definition of
    "daily generation" (used by rpt_generation_daily).

    cod_generation_entity_version_key is the version valid at the last reported
    hour of the day (a version change within a day is rare). Days are Brasília
    local time, like the source.

    It is looked up in dim_generation_entity from the day's last hour instead of
    taken with arg_max() over the hourly rows: tracking a text key across ~88M
    rows was most of this model's build time. Version periods do not overlap and
    cover every generation hour (tested on the dimension), so the lookup finds
    exactly the version of that hour, the same one fct_power_generation carries
    (the version key's not_null test fails if a day ever finds none).

    is_current_day marks the day of the latest published hour: usually a
    partial day (check num_hours_reported), the one operations follows.
#}
with daily as (

    select
        cod_generation_entity_key,
        cast(dtm_power_generation as date) as dte_date,
        max(dtm_power_generation) as dtm_last_reported_hour,
        sum(val_power_generation) as val_generation_mwh,
        avg(val_power_generation) as val_avg_generation_mw,
        max(val_power_generation) as val_max_generation_mw,
        count(*) as num_hours_reported,
        count(val_power_generation) as num_hours_with_value,
        count_if(is_val_power_generation_missing) as num_hours_missing,
        count_if(is_val_power_generation_negative) as num_hours_negative
    from {{ ref('fct_power_generation') }}
    group by cod_generation_entity_key, cast(dtm_power_generation as date)

),

versions as (

    select
        cod_generation_entity_version_key,
        cod_generation_entity_key,
        dtm_valid_from,
        dtm_last_generation
    from {{ ref('dim_generation_entity') }}

)

select
    daily.cod_generation_entity_key,
    daily.dte_date,
    versions.cod_generation_entity_version_key,
    daily.val_generation_mwh,
    daily.val_avg_generation_mw,
    daily.val_max_generation_mw,
    daily.num_hours_reported,
    daily.num_hours_with_value,
    daily.num_hours_missing,
    daily.num_hours_negative,
    daily.dte_date = max(daily.dte_date) over () as is_current_day
from daily
-- left join: a day without a matching version keeps its row and fails the
-- not_null test on cod_generation_entity_version_key instead of disappearing
left join versions
    on daily.cod_generation_entity_key = versions.cod_generation_entity_key
    and daily.dtm_last_reported_hour
        between versions.dtm_valid_from and versions.dtm_last_generation
