-- Point-in-time check of the ML features: the lags must equal the generation
-- of exactly D-1 and D-7, and the target the generation of exactly D+1 (NULL
-- when that day has no data). Any other value means a window looks at the
-- wrong day, i.e. a shifted feature or leakage from the future.
with features as (

    select *
    from {{ ref('ml_generation_daily_features') }}

),

daily as (

    select
        cod_generation_entity_key,
        dte_date,
        val_generation_mwh
    from {{ ref('fct_power_generation_daily') }}

),

checks as (

    select
        features.cod_generation_entity_key,
        features.dte_date,
        'val_generation_mwh_lag_1d' as dsc_feature,
        features.val_generation_mwh_lag_1d as val_feature,
        daily.val_generation_mwh as val_expected
    from features
    left join daily
        on features.cod_generation_entity_key = daily.cod_generation_entity_key
        and daily.dte_date = cast(features.dte_date - interval 1 day as date)

    union all

    select
        features.cod_generation_entity_key,
        features.dte_date,
        'val_generation_mwh_lag_7d',
        features.val_generation_mwh_lag_7d,
        daily.val_generation_mwh
    from features
    left join daily
        on features.cod_generation_entity_key = daily.cod_generation_entity_key
        and daily.dte_date = cast(features.dte_date - interval 7 day as date)

    union all

    select
        features.cod_generation_entity_key,
        features.dte_date,
        'val_target_generation_mwh_next_day',
        features.val_target_generation_mwh_next_day,
        daily.val_generation_mwh
    from features
    left join daily
        on features.cod_generation_entity_key = daily.cod_generation_entity_key
        and daily.dte_date = features.dte_target_date

)

select *
from checks
where val_feature is distinct from val_expected
