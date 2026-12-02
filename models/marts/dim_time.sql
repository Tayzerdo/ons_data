{#
    Grain: one hour. Covers whole calendar years from the first to the last
    year present in the generation data, so the model is deterministic for a
    given dataset. ONS timestamps are local (Brasília) time without time zone.
#}
with bounds as (

    select
        date_trunc('year', min(dtm_power_generation)) as dtm_start,
        date_trunc('year', max(dtm_power_generation))
            + interval 1 year - interval 1 hour as dtm_end
    from {{ ref('fct_power_generation') }}

),

time_spine as (

    select cast(spine.range as timestamp) as dtm_date
    from bounds,
        generate_series(bounds.dtm_start, bounds.dtm_end, interval 1 hour) as spine(range)

)

select

    -- Datetime
    dtm_date,

    -- Date
    cast(dtm_date as date) as dte_date,

    -- Calendar attributes
    extract('year' from dtm_date) as num_year,
    extract('quarter' from dtm_date) as num_quarter,
    extract('month' from dtm_date) as num_month,
    extract('day' from dtm_date) as num_day,
    extract('isodow' from dtm_date) as num_day_of_week,
    extract('hour' from dtm_date) as num_hour,

    -- ISO week attributes (ISO week and ISO year must be used together)
    extract('isoyear' from dtm_date) as num_iso_year,
    extract('week' from dtm_date) as num_iso_week,

    -- Period starts
    date_trunc('week', dtm_date)::date as dte_week,
    date_trunc('month', dtm_date)::date as dte_month,
    date_trunc('quarter', dtm_date)::date as dte_quarter,
    date_trunc('year', dtm_date)::date as dte_year,

    -- Descriptions
    'Week ' || lpad(cast(extract('week' from dtm_date) as varchar), 2, '0')
        || ', ' || cast(extract('isoyear' from dtm_date) as varchar) as dsc_week,
    strftime(dtm_date, '%B %Y') as dsc_month,
    'Q' || cast(extract('quarter' from dtm_date) as varchar)
        || ' ' || cast(extract('year' from dtm_date) as varchar) as dsc_quarter,
    cast(extract('year' from dtm_date) as varchar) as dsc_year,
    strftime(dtm_date, '%A') as dsc_weekday,
    strftime(dtm_date, '%H:00') as dsc_hour,
    extract('isodow' from dtm_date) in (6, 7) as is_weekend

from time_spine
