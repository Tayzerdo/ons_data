{#- A view (reporting is otherwise tables): no dashboard or exposure reads it, and
    summing rpt_generation_daily takes under a second. -#}
{{ config(materialized='view') }}

{#
    Grain: one day x fuel type x plant type x subsystem x state x entity category.

    Daily generation mix: rpt_generation_daily summed over generation entities,
    about a third of its rows, for consumers that slice by attributes rather
    than by entity.

    Every measure is additive, so it can be summed to any level in the BI tool.
    Ratios are computed there from the sums, never averaged:
    - capacity factor = SUM(val_plant_generation_mwh) / SUM(val_capacity_mwh)
      (matched individual plants only; same definition as the capacity_factor
      metric of the semantic layer)
    - share of hours missing = SUM(num_hours_missing) / SUM(num_hours_reported)
#}
select
    -- Date
    dte_date,
    dte_week,
    dte_month,
    num_year,
    num_month,
    num_week,
    is_weekend,

    -- Generation entity attributes
    dsc_fuel_type,
    dsc_plant_type,
    dsc_subsystem_name,
    dsc_state_name,
    dsc_entity_category,

    -- Additive measures
    sum(val_generation_mwh) as val_generation_mwh,
    sum(val_generation_mwh) filter (where val_authorized_power_mw > 0)
        as val_plant_generation_mwh,
    sum(val_authorized_power_mw * num_hours_with_value)
        filter (where val_authorized_power_mw > 0) as val_capacity_mwh,
    count(*) as num_generation_entities,
    sum(num_hours_reported) as num_hours_reported,
    sum(num_hours_missing) as num_hours_missing

from {{ ref('rpt_generation_daily') }}
group by all
