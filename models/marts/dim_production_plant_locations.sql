{{ config(tags=['plant_location']) }}

{#
    Grain: one production plant located by coordinate (cod_plant_entity_key).

    Optional companion of dim_production_plants, built from ANEEL SIGA and the
    EPE WebMap (see int_production_plant_locations). Plants without a valid
    coordinate are not listed: left join from dim_production_plants and fall
    back to id_state. Empty if no location source was loaded.
#}
select
    cod_plant_entity_key,
    val_latitude,
    val_longitude,
    dsc_location_source,
    dsc_location_match_method,
    id_location_ceg,
    dsc_municipalities,
    dsc_plant_phase,
    has_state_mismatch
from {{ ref('int_production_plant_locations') }}
where dsc_location_precision = 'Coordinate'
