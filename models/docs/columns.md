{#
    Shared column definitions, referenced in the .yml files with {{ doc('col_<name>') }}.
    One block per column that appears in more than one model or needs a long
    explanation. Columns used in a single model are described inline in its .yml.
#}

{# ---------------------------------------------------------------- keys -- #}

{% docs col_cod_generation_entity_key %}
Analytical key of a generation entity (a plant or an aggregated group reported by ONS),
built by the `entity_key` macro and shared with the production plant models:

| Identifier availability | Key                                  |
| ----------------------- | ------------------------------------ |
| ONS id + CEG            | ONS id + `_` + CEG                   |
| ONS id only             | ONS id + `_` + normalized plant name |
| CEG only                | CEG + `_` + normalized plant name    |
| Neither                 | normalized plant name                |

Stable across versions: an entity keeps its key when its attributes change.
{% enddocs %}

{% docs col_cod_generation_entity_version_key %}
Surrogate key of one version of a generation entity (SCD type 2).
The fact table joins `dim_generation_entity` on this column.
Joining on `cod_generation_entity_key` alone duplicates the rows of entities
with more than one version.
{% enddocs %}

{% docs col_cod_plant_entity_key %}
Analytical key of a production plant in `modalidade_usina`, built by the same
`entity_key` macro as `cod_generation_entity_key`, so a plant gets the same key
in both sources when its identifiers match.
{% enddocs %}

{# --------------------------------------------------------- identifiers -- #}

{% docs col_id_ons_plant %}
ONS plant identifier (`id_ons`), cleaned with the `clean_id` macro. NULL when not published.
{% enddocs %}

{% docs col_id_aneel_generation_enterprise %}
CEG (Código Único de Empreendimentos de Geração), the ANEEL identifier of a
generation enterprise, cleaned with the `clean_id` macro. NULL when not published.
{% enddocs %}

{% docs col_id_state %}
Brazilian state code (UF), e.g. `SP`, `BA`.
{% enddocs %}

{% docs col_dsc_state_name %}
Brazilian state name as published by ONS.
{% enddocs %}

{% docs col_id_subsystem %}
Code of the SIN subsystem: `N` (North), `NE` (Northeast), `S` (South), `SE` (Southeast/Center-West).
{% enddocs %}

{% docs col_dsc_subsystem_name %}
Subsystem name as published by ONS (latest name within the version).
{% enddocs %}

{# ---------------------------------------------------------- attributes -- #}

{% docs col_dsc_plant_name %}
Plant or entity name, lowercased and trimmed.
{% enddocs %}

{% docs col_dsc_plant_type %}
Plant type as published by ONS: `HIDROELÉTRICA`, `TÉRMICA`, `EOLIELÉTRICA`,
`FOTOVOLTAICA`, `NUCLEAR` or `BOMBEAMENTO`.
{% enddocs %}

{% docs col_dsc_fuel_type %}
Primary fuel or energy source as published by ONS (e.g. Hidráulica, Gás, Eólica, Fotovoltaica, Biomassa, Nuclear).
{% enddocs %}

{% docs col_cod_operational_modality %}
ONS operational modality of the plant (`TIPO I`, `TIPO II-A`, `TIPO II-B`, `TIPO II-C`,
`TIPO III`) or of an aggregated entity (`Conjunto de Usinas`, `Pequenas Usinas (Tipo III)`,
`Pequenas Usinas (MMGD)`). Classified in the seed `ons_operational_modalities`.
{% enddocs %}

{% docs col_dsc_entity_category %}
Category of the generation entity from the seed `ons_operational_modalities`:
`Individual plant` or one of the aggregated groups (plant cluster, small plants group,
distributed generation group). `Not informed` when the modality is missing or unknown.
{% enddocs %}

{% docs col_is_aggregated_entity %}
True when the entity is a group of plants (Conjunto de Usinas, Pequenas Usinas) with no
plant-by-plant counterpart in `modalidade_usina`. These entities are expected not to match a plant.
{% enddocs %}

{% docs col_is_forecast %}
True when the published values are generation forecasts rather than measurements
(Pequenas Usinas Tipo III, per the ONS dictionary). NULL when the dictionary does not say.
{% enddocs %}

{# ---------------------------------------------------------- generation -- #}

{% docs col_dtm_power_generation %}
Generation hour, Brasília local time without time zone, as published by ONS.
{% enddocs %}

{% docs col_val_power_generation %}
Hourly generation in MWmed (average megawatts over the hour, numerically equal to MWh
for one hour). NULL when the source value is empty.
{% enddocs %}

{% docs col_is_val_power_generation_missing %}
True when the source value is empty. The ONS dictionary says it should never be; the row is kept and flagged.
{% enddocs %}

{% docs col_is_val_power_generation_negative %}
True when the value is negative. The ONS dictionary says it should never be; the row is kept and flagged.
{% enddocs %}

{% docs col_is_current_hour %}
True for the rows of the latest hour published by ONS: the current state that
operations follows (e.g. if yesterday is published until 12:00, the 12:00 rows).
It is the system's latest hour, not the wall clock. ONS publishes the latest day
in parts, so an entity whose latest hour is not out yet has no current row: use
rpt_generation_current for each entity's last reported hour.
{% enddocs %}

{# ------------------------------------------------------------- location -- #}

{% docs col_val_latitude %}
Latitude in decimal degrees (WGS 84).
{% enddocs %}

{% docs col_val_longitude %}
Longitude in decimal degrees (WGS 84).
{% enddocs %}

{% docs col_dsc_location_source %}
Source of the coordinate: `ANEEL SIGA` (preferred) or `EPE WebMap`.
{% enddocs %}

{% docs col_dsc_location_match_method %}
How the plant was found in the location source: `CEG` (full CEG) or `CEG core`
(6 digits + check digit, used only when the core is unique in the source).
{% enddocs %}

{% docs col_has_state_mismatch %}
True when the SIGA main state differs from the ONS state: check the coordinate.
{% enddocs %}

{% docs col_dsc_operating_stage %}
Current operating stage of the generation entity, from its generation history
(dim_generation_entity_operating_stage): Generating, Standby, Commissioning,
Inactive, Never generated or Not reporting.
{% enddocs %}

{% docs col_is_in_operation %}
True when the entity can still generate (stage Commissioning, Generating or
Standby). Filter on it for capacity factors: inactive plants still report
hours.
{% enddocs %}

{% docs col_dsc_run_type %}
'pipeline' for a run of `python -m pipeline` (locally, in Docker or as an
Airflow DAG run), which has ingestion steps and a time-based run id such as
20261212T180448Z-342c68; 'dbt only' for a plain dbt command, whose run id is
the dbt invocation id (a UUID).
{% enddocs %}
