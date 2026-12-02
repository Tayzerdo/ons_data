{{ config(tags=['plant_location']) }}

{#
    Grain: one point of the EPE WebMap (layer + feature). A CEG can appear in
    more than one layer; int_production_plant_locations picks one point per CEG.

    If raw.epe_power_plants has not been loaded, the model is empty instead of
    failing (macro optional_source).
#}
with source as (

    {{ optional_source(
        'epe_raw', 'epe_power_plants',
        {
            'layer_id': 'integer', 'layer_name': 'varchar', 'dsc_status': 'varchar',
            'objectid': 'integer', 'ceg': 'varchar', 'nome': 'varchar',
            'longitude': 'double', 'latitude': 'double'
        },
        'plants will not be located by EPE. Run: python -m ingestion.extract_epe_plants'
    ) }}

),

renamed as (

    select
        {{ clean_id('ceg') }} as id_aneel_generation_enterprise,
        regexp_extract(lower(ceg), '([0-9]{6}-[0-9])', 1) as id_aneel_ceg_core,
        lower(trim(nome)) as dsc_plant_name,
        dsc_status,
        layer_name as dsc_layer_name,
        layer_id,
        objectid,
        cast(latitude as double) as val_latitude,
        cast(longitude as double) as val_longitude
    from source

)

select
    *,
    coalesce(
        val_latitude between -34.0 and 6.0
        and val_longitude between -75.0 and -28.0,
        false
    ) as is_valid_coordinate
from renamed
