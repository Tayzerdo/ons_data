{#
    modalidade_usina is a current-state file that ONS overwrites. This snapshot
    keeps its history: every distinct source record gets dbt_valid_from /
    dbt_valid_to, and records that disappear from the source are closed
    (hard_deletes='invalidate'). Run `dbt snapshot` after each ingestion.

    The source has no natural key (a plant can appear once per operation
    center / connection point / authorized power), so the key is a hash of the
    whole record.
#}
{% snapshot snp_modalidade_usina %}

{{
    config(
        unique_key='cod_plant_record_key',
        strategy='check',
        check_cols=['cod_plant_record_key'],
        hard_deletes='invalidate',
    )
}}

select distinct
    {{ dbt_utils.generate_surrogate_key([
        'nom_usina', 'ceg', 'nom_modalidadeoperacao', 'val_potenciaautorizada',
        'sgl_centrooperacao', 'nom_pontoconexao', 'id_estado', 'nom_estado',
        'sts_aneel', 'id_ons'
    ]) }} as cod_plant_record_key,
    nom_usina,
    ceg,
    nom_modalidadeoperacao,
    val_potenciaautorizada,
    sgl_centrooperacao,
    nom_pontoconexao,
    id_estado,
    nom_estado,
    sts_aneel,
    id_ons
from {{ source('ons_raw', 'modalidade_usina') }}

{% endsnapshot %}
