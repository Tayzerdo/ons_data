{#
    Grain: one production plant (cod_plant_entity_key).

    Records of the same plant differ in operation center, connection point and,
    for a few plants, in authorized power or other attributes. Multi-valued
    attributes are listed; for the rest a deterministic value is chosen and
    has_conflicting_attributes flags plants where the source disagrees.
#}
with plant_records as (

    select *
    from {{ ref('stg_production_plants') }}

)

select
    cod_plant_entity_key,
    min(id_ons_plant) as id_ons_plant,
    min(id_aneel_generation_enterprise) as id_aneel_generation_enterprise,
    min(dsc_plant_name) as dsc_plant_name,
    min(cod_operational_modality) as cod_operational_modality,
    min(id_state) as id_state,
    min(dsc_state_name) as dsc_state_name,
    min(id_aneel_status) as id_aneel_status,
    min(dsc_aneel_status) as dsc_aneel_status,
    min(val_authorized_power_mw) as val_authorized_power_mw_min,
    max(val_authorized_power_mw) as val_authorized_power_mw_max,
    string_agg(distinct cod_operational_center, '; ' order by cod_operational_center)
        as dsc_operational_centers,
    string_agg(distinct dsc_connection_point, '; ' order by dsc_connection_point)
        as dsc_connection_points,
    count(*) as num_source_records,
    (
        count(distinct dsc_plant_name) > 1
        or count(distinct cod_operational_modality) > 1
        or count(distinct id_state) > 1
        or count(distinct id_aneel_status) > 1
        or count(distinct val_authorized_power_mw) > 1
    ) as has_conflicting_attributes
from plant_records
group by cod_plant_entity_key
