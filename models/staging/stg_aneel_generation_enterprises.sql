{{ config(tags=['plant_location']) }}

{#
    Grain: one source record of ANEEL SIGA. A CEG is expected once, but the
    source is not guaranteed to be unique; int_production_plant_locations picks
    one record per CEG.

    If raw.siga_empreendimentos has not been loaded, the model is empty (with a
    log message) instead of failing (macro optional_source).

    Coordinates are published as text with a comma decimal separator. They are
    kept as parsed and flagged by is_valid_coordinate (inside Brazil's bounding
    box, including oceanic islands, and not 0/0) instead of being removed.
#}
with source as (

    {{ optional_source(
        'aneel_raw', 'siga_empreendimentos',
        {
            'codceg': 'varchar', 'nomempreendimento': 'varchar', 'sigufprincipal': 'varchar',
            'dscfaseusina': 'varchar', 'dscmuninicpios': 'varchar',
            'numcoordnempreendimento': 'varchar', 'numcoordeempreendimento': 'varchar',
            'source_file': 'varchar', 'source_sha256': 'varchar'
        },
        'plants will not be located by ANEEL SIGA. Run: python -m ingestion.extract_siga'
    ) }}

),

renamed as (

    select
        {{ clean_id('codceg') }} as id_aneel_generation_enterprise,
        regexp_extract(lower(codceg), '([0-9]{6}-[0-9])', 1) as id_aneel_ceg_core,
        lower(trim(nomempreendimento)) as dsc_aneel_plant_name,
        nullif(upper(trim(sigufprincipal)), '') as id_state,
        nullif(trim(dscfaseusina), '') as dsc_aneel_plant_phase,
        nullif(trim(dscmuninicpios), '') as dsc_municipalities,
        nullif(trim(numcoordnempreendimento), '') as val_latitude_raw,
        nullif(trim(numcoordeempreendimento), '') as val_longitude_raw,
        try_cast(replace(trim(numcoordnempreendimento), ',', '.') as double) as val_latitude,
        try_cast(replace(trim(numcoordeempreendimento), ',', '.') as double) as val_longitude,
        source_file,
        source_sha256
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
