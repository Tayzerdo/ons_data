{% docs __overview__ %}
# ONS Hourly Generation Data Platform

Hourly electricity generation from the Brazilian National Electric System Operator (ONS),
transformed with dbt on DuckDB into a dimensional model.

## Start here

| Model | Grain | Use it for |
| ----- | ----- | ---------- |
| `fct_power_generation` | generation entity × hour | generation measures |
| `dim_power_generation_information` | generation entity version (SCD2) | plant type, fuel, modality, subsystem, state |
| `dim_production_plants` | production plant | authorized power, ANEEL status, operation centers |
| `dim_production_plant_locations` | located plant (optional) | coordinates for maps |
| `dim_time` | hour | calendar and ISO-week attributes |

Join the fact to the generation dimension on `cod_generation_entity_version_key`,
and to `dim_time` on `dtm_power_generation = dtm_date`.

## Layers

`staging` (renamed and typed sources) → `intermediate` (grain changes, matching, versioning)
→ `marts` (star schema). Monitoring views live in `data_quality`, seeds in `reference`.

## Column naming conventions

| Prefix | Meaning | Example |
| ------ | ------- | ------- |
| `cod_` | code or key (surrogate or business) | `cod_generation_entity_key` |
| `id_`  | identifier published by the source | `id_ons_plant`, `id_state` |
| `dsc_` | descriptive text | `dsc_plant_type` |
| `val_` | numeric value or measure | `val_power_generation` |
| `num_` | count, number or ordinal | `num_version`, `num_year` |
| `dtm_` | timestamp | `dtm_valid_from` |
| `dte_` | date | `dte_month` |
| `is_` / `has_` | boolean flag | `is_current`, `has_conflicting_attributes` |
{% enddocs %}
