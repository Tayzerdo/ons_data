{#
    Grain: one generation entity per day (dte_date).

    Training table for next-day generation forecasting: each row holds what is
    known at the end of day D (features) and the generation of day D+1 (target).

    Point-in-time rules (no leakage):
    - generation features only use days <= D (lags, rolling windows ending at D);
    - entity attributes come from the SCD2 version valid on day D;
    - calendar features describe the target day, which is known in advance;
    - the target is the only column that looks at D+1.

    Windows are defined on calendar days (RANGE over dte_date), not on rows: a
    missing day makes a lag NULL instead of silently shifting it to another date.

    Not point-in-time: val_authorized_power_mw (and the capacity factors built
    on it) uses the current authorized power of the matched plant.
#}
with daily as (

    select *
    from {{ ref('fct_power_generation_daily') }}

),

entities as (

    select *
    from {{ ref('dim_power_generation_information') }}

),

plants as (

    select *
    from {{ ref('dim_production_plants') }}

),

base as (

    select
        daily.*,
        entities.dsc_plant_type,
        entities.dsc_fuel_type,
        entities.cod_operational_modality,
        entities.dsc_entity_category,
        entities.is_aggregated_entity,
        entities.is_forecast,
        entities.id_subsystem,
        entities.id_state,
        entities.cod_plant_entity_key,
        plants.val_authorized_power_mw_max as val_authorized_power_mw,
        case
            when plants.val_authorized_power_mw_max > 0 and daily.num_hours_with_value > 0
                then daily.val_generation_mwh
                    / (plants.val_authorized_power_mw_max * daily.num_hours_with_value)
        end as val_capacity_factor,
        daily.num_hours_with_value = 24 as is_complete_day
    from daily
    inner join entities
        on daily.cod_generation_entity_version_key = entities.cod_generation_entity_version_key
    left join plants
        on entities.cod_plant_entity_key = plants.cod_plant_entity_key

),

features as (

    select
        -- Keys
        cod_generation_entity_key,
        dte_date,
        cast(dte_date + interval 1 day as date) as dte_target_date,

        -- Entity attributes on day D (point-in-time)
        dsc_plant_type,
        dsc_fuel_type,
        cod_operational_modality,
        dsc_entity_category,
        is_aggregated_entity,
        is_forecast,
        id_subsystem,
        id_state,
        cod_plant_entity_key,
        val_authorized_power_mw,

        -- Calendar of the target day (known in advance)
        extract('isodow' from dte_date + interval 1 day) as num_target_day_of_week,
        extract('month' from dte_date + interval 1 day) as num_target_month,
        extract('doy' from dte_date + interval 1 day) as num_target_day_of_year,
        extract('isodow' from dte_date + interval 1 day) in (6, 7) as is_target_weekend,

        -- Generation on day D and before
        val_generation_mwh,
        max(val_generation_mwh) over w_lag_1d as val_generation_mwh_lag_1d,
        max(val_generation_mwh) over w_lag_7d as val_generation_mwh_lag_7d,
        avg(val_generation_mwh) over w_7d as val_generation_mwh_avg_7d,
        avg(val_generation_mwh) over w_28d as val_generation_mwh_avg_28d,
        stddev_samp(val_generation_mwh) over w_7d as val_generation_mwh_std_7d,
        max(val_generation_mwh) over w_7d as val_generation_mwh_max_7d,
        min(val_generation_mwh) over w_7d as val_generation_mwh_min_7d,
        val_max_generation_mw as val_peak_generation_mw,
        val_capacity_factor,
        avg(val_capacity_factor) over w_7d as val_capacity_factor_avg_7d,

        -- Data quality on day D and before
        num_hours_with_value,
        is_complete_day,
        count(*) over w_7d as num_days_reported_7d,
        sum(num_hours_missing) over w_7d / sum(num_hours_reported) over w_7d
            as val_missing_hours_share_7d,
        date_diff('day', min(dte_date) over w_history, dte_date) as num_days_since_first_report,

        -- Target: generation of day D+1 (the only column that looks ahead)
        max(val_generation_mwh) over w_lead_1d as val_target_generation_mwh_next_day,
        coalesce(bool_or(is_complete_day) over w_lead_1d, false) as is_target_complete

    from base
    window
        w_lag_1d as (
            partition by cod_generation_entity_key order by dte_date
            range between interval 1 day preceding and interval 1 day preceding
        ),
        w_lag_7d as (
            partition by cod_generation_entity_key order by dte_date
            range between interval 7 day preceding and interval 7 day preceding
        ),
        w_7d as (
            partition by cod_generation_entity_key order by dte_date
            range between interval 6 day preceding and current row
        ),
        w_28d as (
            partition by cod_generation_entity_key order by dte_date
            range between interval 27 day preceding and current row
        ),
        w_history as (
            partition by cod_generation_entity_key order by dte_date
            range between unbounded preceding and current row
        ),
        w_lead_1d as (
            partition by cod_generation_entity_key order by dte_date
            range between interval 1 day following and interval 1 day following
        )

)

select
    *,
    -- Rows usable to train a next-day model: complete day D and complete target day
    is_complete_day and is_target_complete as is_training_row
from features
