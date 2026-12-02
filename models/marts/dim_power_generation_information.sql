{#
    Grain: one version of a generation entity (SCD type 2).
    Join the fact on cod_generation_entity_version_key; joining on
    cod_generation_entity_key alone duplicates rows of entities with several versions.
#}
with versions as (

    select *
    from {{ ref('int_generation_entity_versions') }}

),

modalities as (

    select *
    from {{ ref('ons_operational_modalities') }}

),

plant_match as (

    select *
    from {{ ref('int_generation_entity_plant_match') }}

)

select
    versions.cod_generation_entity_version_key,
    versions.cod_generation_entity_key,
    versions.num_version,
    versions.id_ons_plant,
    versions.id_aneel_generation_enterprise,
    versions.dsc_plant_name,
    versions.dsc_plant_type,
    versions.dsc_fuel_type,
    versions.cod_operational_modality,
    coalesce(modalities.dsc_entity_category, 'Not informed') as dsc_entity_category,
    modalities.is_aggregated_entity,
    modalities.is_forecast,
    versions.id_subsystem,
    versions.dsc_subsystem_name,
    versions.id_state,
    versions.dsc_state_name,
    plant_match.cod_plant_entity_key,
    coalesce(
        plant_match.dsc_plant_match_method,
        case
            when modalities.is_aggregated_entity then 'Not applicable (aggregated entity)'
            else 'Not matched'
        end
    ) as dsc_plant_match_method,
    plant_match.num_plant_candidates,
    versions.dtm_valid_from,
    versions.dtm_valid_to,
    versions.dtm_last_generation,
    versions.is_current
from versions
left join modalities
    on versions.cod_operational_modality = modalities.cod_operational_modality
left join plant_match
    on versions.cod_generation_entity_key = plant_match.cod_generation_entity_key
