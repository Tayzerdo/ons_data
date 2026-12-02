{{ config(tags=['plant_location']) }}

{# Production plants per location source, match method and precision. #}
select
    dsc_location_source,
    dsc_location_match_method,
    dsc_location_precision,
    count(*) as num_plants,
    round(100 * count(*) / sum(count(*)) over (), 2) as pct_plants,
    count_if(has_state_mismatch) as num_state_mismatch
from {{ ref('int_production_plant_locations') }}
group by all
order by dsc_location_source, dsc_location_match_method, dsc_location_precision
