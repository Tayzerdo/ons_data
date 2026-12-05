{#
    Grain: one day. Daily calendar for daily facts and reports
    (fct_power_generation_daily, rpt_generation_daily).

    Derived from dim_time (its midnight row of each day), so the hourly and
    daily calendars share one definition and cover the same whole years.
#}
select
    dte_date,
    num_year,
    num_quarter,
    num_month,
    num_day,
    num_day_of_week,
    num_iso_year,
    num_iso_week,
    dte_week,
    dte_month,
    dte_quarter,
    dte_year,
    dsc_week,
    dsc_month,
    dsc_quarter,
    dsc_year,
    dsc_weekday,
    is_weekend
from {{ ref('dim_time') }}
where num_hour = 0
