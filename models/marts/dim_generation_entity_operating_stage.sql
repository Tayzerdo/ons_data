{#
    Grain: one generation entity (cod_generation_entity_key).

    Operating stage of each entity, derived from its generation history as of
    the latest published day (dte_reference), not the wall clock.

    The source stage fields do not tell these stages apart: the ANEEL status in
    modalidade_usina is 'Active' for almost every plant (including plants that
    stopped generating years ago) and exists only for individual plants; the
    EPE phase (Existing / Planned) lags, and ANEEL SIGA's phase is often not
    loaded. Generation itself is the reliable signal. Stages, checked in order:

    - Not reporting: no record within operating_stage_not_reporting_days
      (retired, renamed or merged entities).
    - Never generated: reports, but never above zero.
    - Commissioning: first generation within operating_stage_commissioning_days.
    - Generating: generated within operating_stage_generating_days.
    - Standby: no generation for longer, but within operating_stage_inactive_days
      (e.g. thermal backup plants waiting for dispatch, biomass off-season).
    - Inactive: reports, but no generation for operating_stage_inactive_days or
      more (stopped plants that still send zero or empty hours).

    is_in_operation (Commissioning, Generating, Standby) is the filter for
    capacity factors: inactive plants still report hours, and their authorized
    power would otherwise count as unused capacity.

    The stage is the current one: applied to older periods it describes the
    entity today, not then.
#}
with daily as (

    select
        cod_generation_entity_key,
        dte_date,
        val_generation_mwh
    from {{ ref('fct_power_generation_daily') }}

),

reference as (

    select max(dte_date) as dte_reference
    from daily

),

activity as (

    select
        cod_generation_entity_key,
        min(dte_date) as dte_first_reported,
        max(dte_date) as dte_last_reported,
        min(dte_date) filter (where val_generation_mwh > 0) as dte_first_generation,
        max(dte_date) filter (where val_generation_mwh > 0) as dte_last_generation
    from daily
    group by cod_generation_entity_key

),

staged as (

    select
        activity.*,
        reference.dte_reference,
        date_diff('day', activity.dte_last_generation, reference.dte_reference)
            as num_days_since_last_generation,
        case
            when activity.dte_last_reported
                < reference.dte_reference - {{ var('operating_stage_not_reporting_days') }}
                then 'Not reporting'
            when activity.dte_first_generation is null
                then 'Never generated'
            when activity.dte_first_generation
                > reference.dte_reference - {{ var('operating_stage_commissioning_days') }}
                then 'Commissioning'
            when activity.dte_last_generation
                > reference.dte_reference - {{ var('operating_stage_generating_days') }}
                then 'Generating'
            when activity.dte_last_generation
                > reference.dte_reference - {{ var('operating_stage_inactive_days') }}
                then 'Standby'
            else 'Inactive'
        end as dsc_operating_stage
    from activity
    cross join reference

)

select
    cod_generation_entity_key,
    dsc_operating_stage,
    dsc_operating_stage in ('Commissioning', 'Generating', 'Standby') as is_in_operation,
    dte_first_reported,
    dte_last_reported,
    dte_first_generation,
    dte_last_generation,
    num_days_since_last_generation,
    dte_reference
from staged
