# ONS Hourly Generation Data Platform

## Project Overview

This project builds a data pipeline using hourly electricity generation data from the Brazilian National Electric System Operator (ONS).

The goal is to transform raw public data into reliable analytical datasets using a modern data engineering and analytics engineering architecture.

### Tech Stack

- **Python** — data extraction and ingestion
- **DuckDB** — local data storage
- **dbt** — data transformation, modeling, and testing
- **Airflow** — orchestration (planned)
- **Tableau** — visualization (planned)

---

## Architecture

```text
ONS Open Data (S3)
      |
      v
Python Ingestion (incremental, per file)
      |
      v
DuckDB raw            -> dbt snapshot (history of modalidade_usina)
      |
      v
dbt staging -> intermediate -> marts
      |
      v
Analytics / Tableau
```

Each dbt layer is built in its own DuckDB schema: `staging`, `intermediate`, `marts`, `data_quality`, `reference` (seeds) and `snapshots`.

---

## Getting Started

```bash
pip install -r requirements.txt
cp profiles.yml.example ~/.dbt/profiles.yml   # if you don't have an ons_data profile yet
dbt deps

# 1. Ingestion (run from the project root)
python -m ingestion.extract_generation          # incremental: only new/changed files
python -m ingestion.extract_modalidade

# 2. Transformation and tests
dbt build                                       # seeds, snapshot, models and tests
dbt source freshness
```

`extract_generation` options: `--dry-run` (list files that would be loaded) and `--full-refresh` (reload everything). Set `ONS_DB_PATH` to use another database file.

---

## Data Sources

**Source:** ONS Open Data. The data dictionaries are published with each dataset.

| Raw table               | Dataset                                   | Dictionary |
| ----------------------- | ----------------------------------------- | ---------- |
| `raw.generation`        | Geração por Usina em Base Horária         | [DicionarioDados_GeracaoPorUsina.pdf](https://ons-aws-prod-opendata.s3.amazonaws.com/dataset/geracao_usina_2_ho/DicionarioDados_GeracaoPorUsina.pdf) |
| `raw.modalidade_usina`  | Modalidade de Operação da Usina           | [DicionarioDados_Modalidade_Operacao_Usina.pdf](https://ons-aws-prod-opendata.s3.amazonaws.com/dataset/modalidade_usina/DicionarioDados_Modalidade_Operacao_Usina.pdf) |
| `raw.ingestion_control` | One row per loaded file (ETag, row count) | — |

Generation data uses yearly files for 2000–2021 and monthly files from 2022 onward. ONS re-publishes historical files: the ingestion compares each file's S3 ETag with `raw.ingestion_control` and replaces the rows of changed files atomically.

`modalidade_usina` holds the current state only, so `dbt snapshot` (`snapshots.snp_modalidade_usina`) keeps its history from the first run onward.

### Why the two sources cannot be fully reconciled

According to the generation dictionary, the generation dataset reports not only individual plants but also:

- **Conjuntos de Usinas**: clusters of Tipo II-C plants defined in Ajustamentos Operativos.
- **Pequenas Usinas (Tipo III)**: groups of small plants with no relationship with ONS; their values are **generation forecasts**.
- **Pequenas Usinas (MMGD)**: distributed generation groups.

These aggregated entities have no plant-by-plant counterpart in `modalidade_usina`, so they are classified (seed `ons_operational_modalities`) and reported as *expected* non-matches. For individual plants, the match uses ONS id + CEG, then CEG, then ONS id.

---

## Data Modeling

### Fact: `fct_power_generation`

**Grain:** one generation entity per hour.

- `dtm_power_generation`
- `cod_generation_entity_version_key` → `dim_power_generation_information`
- `cod_generation_entity_key`
- `val_power_generation` (MWmed), `is_val_power_generation_missing`, `is_val_power_generation_negative`

Join the dimension on **`cod_generation_entity_version_key`**. Joining on `cod_generation_entity_key` alone duplicates the rows of entities that have more than one version.

`fct_power_generation_current` holds the latest published hour (a global snapshot, not the latest value of each entity).

### Dimension: `dim_power_generation_information` (SCD type 2)

One row per version of a generation entity. A new version starts when plant name, plant type, fuel type, operational modality, subsystem id, state id or identifiers change. Versions are built with gaps-and-islands, so a change A → B → A produces three non-overlapping versions.

Main columns: `cod_generation_entity_version_key`, `cod_generation_entity_key`, `num_version`, descriptive attributes, `dsc_entity_category`, `is_aggregated_entity`, `is_forecast`, `cod_plant_entity_key`, `dsc_plant_match_method`, `dtm_valid_from`, `dtm_valid_to` (exclusive, NULL for the current version), `dtm_last_generation`, `is_current`.

### Generation Entity Key

`cod_generation_entity_key` is built by the `entity_key` macro, shared with the production plant models:

| Identifier availability | Key construction                         |
| ----------------------- | ---------------------------------------- |
| ONS + ANEEL             | ONS identifier + ANEEL identifier        |
| ONS only                | ONS identifier + normalized plant name   |
| ANEEL only              | ANEEL identifier + normalized plant name |
| Neither                 | Normalized plant name                    |

### Dimension: `dim_production_plants`

`modalidade_usina` has one record per plant × operation center × connection point × authorized power. The dimension is at plant grain (`cod_plant_entity_key`): operation centers and connection points are listed, authorized power is given as min/max, and `has_conflicting_attributes` flags plants whose records disagree. The record-level data is in `stg_production_plants`.

### Dimension: `dim_time`

Hourly calendar covering the full years present in the fact. Calendar year/month/quarter and ISO year/week are separate columns.

---

## Data Quality

Source values are **preserved and flagged**, never silently removed.

Errors (block the build):

- Entity keys not null; entity + hour unique in staging and fact.
- Fact row count equals staging (the version join neither drops nor duplicates rows).
- Fact → dimension version and fact → `dim_time` relationships.
- Dimension versions do not overlap; exactly one current version per entity.
- Every non-empty `val_geracao` is numeric.
- ONS id / CEG pair unique per hour; accepted values for ANEEL status and operational modality.
- `fct_power_generation_current` contains only the latest global hour.

Warnings (source deviations from the dictionary, kept and monitored):

- Missing generation values (dictionary: never null).
- Negative generation values (dictionary: never negative).
- Missing CEG in `modalidade_usina` (dictionary: never null).

Source freshness on `raw.generation`: warn after 45 days, error after 90.

Monitoring views in the `data_quality` schema (tag `data_quality`): reconciliation between sources, ID completeness and hourly value completeness.

---

## Project Structure

```text
ons_data/
├── data/                 # local DuckDB database (not committed)
├── ingestion/            # Python ingestion (S3 listing, incremental loads)
├── macros/               # entity_key, clean_id, generate_schema_name
├── models/
│   ├── staging/
│   ├── intermediate/
│   ├── marts/
│   └── data_quality/
├── seeds/                # aneel_status, ons_operational_modalities
├── snapshots/            # snp_modalidade_usina
├── tests/                # singular data tests
├── analyses/
├── dbt_project.yml
├── profiles.yml.example
├── requirements.txt
└── README.md
```

---

## Project Roadmap

### Completed

- Discovered and ingested ONS generation data from S3 (paginated listing).
- Incremental ingestion with ETag-based change detection for re-published historical files.
- Configured dbt sources (documented from the ONS dictionaries) and staging models.
- Implemented the generation entity key strategy as a shared macro.
- SCD2 dimension with non-overlapping versions and a version key used by the fact.
- Classified aggregated generation entities and matched individual plants to `modalidade_usina`.
- Defined the production plant grain and built the plant-level dimension.
- History of `modalidade_usina` with a dbt snapshot.
- Data quality tests aligned with the source dictionaries.

### Backlog

- Investigate operational-stage classification and its effect on generation measurements.
- Add Airflow orchestration.
- Improve pipeline monitoring and alerting.
- Build Tableau dashboards on top of the validated analytical models.
- Add Docker and CI/CD support.

## Project Goal

Build a reproducible and maintainable pipeline that transforms public electricity generation data into reliable analytical datasets, with a focus on data quality, dimensional modeling, and automation.
