{#
    Grain: one source record of modalidade_usina. A plant (ONS id + CEG) can have
    several records: one per operation center, connection point and authorized
    power published by ONS. The plant-level view is int_production_plants.
#}
with source as (

    select *
    from {{ source('ons_raw', 'modalidade_usina') }}

),

renamed as (

    select
        {{ dbt_utils.generate_surrogate_key([
            'nom_usina', 'ceg', 'nom_modalidadeoperacao', 'val_potenciaautorizada',
            'sgl_centrooperacao', 'nom_pontoconexao', 'id_estado', 'nom_estado',
            'sts_aneel', 'id_ons'
        ]) }} as cod_plant_record_key,
        {{ clean_id('id_ons') }} as id_ons_plant,
        {{ clean_id('ceg') }} as id_aneel_generation_enterprise,
        lower(trim(nom_usina)) as dsc_plant_name,
        nullif(trim(nom_modalidadeoperacao), '') as cod_operational_modality,
        try_cast(nullif(trim(val_potenciaautorizada), '') as double) as val_authorized_power_mw,
        nullif(trim(sgl_centrooperacao), '') as cod_operational_center,
        nullif(trim(nom_pontoconexao), '') as dsc_connection_point,
        trim(id_estado) as id_state,
        trim(nom_estado) as dsc_state_name,
        nullif(upper(trim(sts_aneel)), '') as id_aneel_status,
        source_file,
        source_etag
    from source

)

select
    {{ entity_key('renamed.id_ons_plant', 'renamed.id_aneel_generation_enterprise', 'renamed.dsc_plant_name') }}
        as cod_plant_entity_key,
    renamed.*,
    coalesce(status.dsc_aneel_status, 'Not informed') as dsc_aneel_status
from renamed
left join {{ ref('aneel_status') }} as status
    on renamed.id_aneel_status = status.cod_aneel_status
