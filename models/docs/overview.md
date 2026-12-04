{% docs __overview__ %}
# ONS Hourly Generation Data Platform

Hourly electricity generation from the Brazilian National Electric System Operator (ONS),
transformed with dbt on DuckDB into a dimensional model.

## Start here

| Model | Grain | Use it for |
| ----- | ----- | ---------- |
| `fct_power_generation` | generation entity × hour | generation measures |
| `fct_power_generation_daily` | generation entity × day | daily generation measures |
| `dim_power_generation_information` | generation entity version (SCD2) | plant type, fuel, modality, subsystem, state |
| `dim_production_plants` | production plant | authorized power, ANEEL status, operation centers |
| `dim_production_plant_locations` | located plant (optional) | coordinates for maps |
| `dim_time` | hour | calendar and ISO-week attributes |

Reporting tables (`reporting` schema), every attribute pre-joined for BI tools:

| Model | Grain | Use it for |
| ----- | ----- | ---------- |
| `rpt_generation_daily` | generation entity × day | trends: daily generation, capacity factor |
| `rpt_generation_current` | generation entity reporting in the last 7 days | operations: last reported hour, load factor, entities lagging behind |
| `rpt_plant_locations` | generation entity | maps: coordinates, or state for entities without one |

Data science (`ml` schema, also exported to `data/ml/*.parquet`):

| Model | Grain | Use it for |
| ----- | ----- | ---------- |
| `ml_generation_daily_features` | generation entity × day | next-day generation forecasting; point-in-time features and target |

For metric questions ("total generation by fuel type and month"), use the
**semantic layer** (`models/semantic/`): MetricFlow writes the joins, including
the SCD2 version join.

Join the fact to the generation dimension on `cod_generation_entity_version_key`,
and to `dim_time` on `dtm_power_generation = dtm_date`.

## Layers

`staging` (renamed and typed sources) → `intermediate` (grain changes, matching, versioning)
→ `marts` (star schema) → `reporting` (wide tables for BI). Monitoring views live in `data_quality`, seeds in `reference`.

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
