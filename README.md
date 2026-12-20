# ONS Hourly Generation Data Platform

[![CI](https://github.com/Tayzerdo/ons_data/actions/workflows/ci.yml/badge.svg)](https://github.com/Tayzerdo/ons_data/actions/workflows/ci.yml)

**[Browse the data catalog (dbt docs)](https://tayzerdo.github.io/ons_data/)**: every model, column and test, with lineage.

## Project Overview

This project builds a data pipeline using hourly electricity generation data from the Brazilian National Electric System Operator (ONS).

The goal is to transform raw public data into reliable analytical datasets using a modern data engineering and analytics engineering architecture.

### Tech Stack

- **Python** — data extraction and ingestion
- **DuckDB** — local data storage
- **dbt** — data transformation, modeling, and testing
- **MetricFlow** — semantic layer (dbt Semantic Layer metrics)
- **Docker** — reproducible image of the whole pipeline ([Dockerfile](Dockerfile), [docker-compose.yml](docker-compose.yml))
- **Airflow** — orchestration: a daily DAG that runs each pipeline step in the Docker image ([airflow/](airflow/dags/ons_pipeline.py))
- **Grafana** — pipeline monitoring dashboard, fed from Postgres ([grafana/](grafana/docker-compose.yml))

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
dbt staging -> intermediate -> marts -> reporting
      |
      v
Semantic layer (MetricFlow) and reporting tables

Run log: every ingestion step and dbt node -> ops.* -> monitoring.* views
```

`python -m pipeline` runs all steps in order under one run id.

Each dbt layer is built in its own DuckDB schema: `staging`, `intermediate`, `marts`, `reporting`, `data_quality`, `monitoring`, `reference` (seeds) and `snapshots`. The run log is in `ops`.

---

## Getting Started

Requires Python 3.11+.

```bash
pip install -r requirements.txt
cp profiles.yml.example ~/.dbt/profiles.yml   # if you don't have an ons_data profile yet
cp .env.example .env                          # optional: alert email settings (see Alerting > Email)
dbt deps

# Whole pipeline (run from the project root): ingestion, then dbt build
python -m pipeline
python -m pipeline --skip-locations             # without the optional EPE / SIGA loads
python -m pipeline --from-step dbt_build        # resume from a step after a failure

dbt source freshness
```

Steps can also run one by one:

```bash
python -m ingestion.extract_generation          # incremental: only new/changed files
python -m ingestion.extract_modalidade
python -m ingestion.extract_epe_plants          # optional: plant coordinates (EPE WebMap)
python -m ingestion.extract_siga                # optional: plant coordinates (ANEEL SIGA)
dbt build                                       # seeds, snapshot, models and tests
```

`extract_generation` options: `--dry-run` (list files that would be loaded) and `--full-refresh` (reload everything). Set `ONS_DB_PATH` to use another database file.

### With Docker

The image contains Python 3.11, the ingestion code, dbt with its packages and the MetricFlow CLI, so nothing else needs to be installed. dbt uses the profile in [docker/profiles.yml](docker/profiles.yml).

```bash
docker compose build                                         # build the image
docker compose run --rm pipeline                             # whole pipeline
docker compose run --rm pipeline python -m pipeline --skip-locations
docker compose run --rm pipeline dbt build -s reporting      # any dbt command
docker compose run --rm pipeline python -m pipeline.alerts
docker compose up docs                                       # dbt docs on http://localhost:8080
```

`data/` (the DuckDB file) and `logs/` are mounted from the project folder, so a container run and a local run use the same files. DuckDB allows one writing process, so don't run the pipeline in the container and locally at the same time.

The image runs as a non-root user with uid 1000. On Linux, the mounted folders must be writable by that uid; Docker Desktop on macOS and Windows handles this automatically. The full build processes about 88M hourly rows. Inside the container DuckDB is capped at 6 GB (`DUCKDB_MEMORY_LIMIT`) with 2 dbt threads (`DBT_THREADS`), and spills to the named volume `duckdb_tmp` (`DUCKDB_TEMP_DIRECTORY`), so it leaves headroom in a Docker Desktop VM of 8 GB (a full build takes about 7 minutes on a Mac). A 4 GB cap was too tight: DuckDB failed with "Corrupt temporary file" while spilling heavily. Without the cap it would take 80% of the VM and spill to the mounted `data/` folder, which is slow on macOS. On a Mac, a run in the container is slower than a local run, because Docker Desktop runs Linux in a VM; Docker is for reproducibility, CI and deployment, and local runs stay the fastest way to develop.

### With Airflow

[airflow/docker-compose.yml](airflow/docker-compose.yml) runs Airflow 3 (LocalExecutor, Postgres metadata database) and the DAG [ons_pipeline](airflow/dags/ons_pipeline.py):

```text
extract_generation >> extract_modalidade >> is_location_day >> extract_epe_plants >> extract_siga >> dbt_build >> check_alerts
```

```bash
docker compose build                                    # the ons_data image the tasks run
echo "ONS_DATA_HOST_DIR=$PWD" > airflow/.env            # once: the repo path on the host
docker compose -f airflow/docker-compose.yml up -d      # UI on http://localhost:8081
docker compose -f airflow/docker-compose.yml down       # stop (keeps the Airflow metadata)
```

- **One container per task.** Each task is a `DockerOperator` that starts the `ons_data` image and runs one step (`python -m pipeline --only <step> --run-id <id> --skip-alerts`), with the same mounts as `docker compose run`. Airflow and dbt never share Python dependencies, and the stock `apache/airflow` image is used unchanged. The scheduler gets the Docker socket to start the containers; rebuild the image (`docker compose build`) after changing the code.
- **One pipeline run per DAG run.** All tasks record under the same run id (`<scheduled time>Z-airflow`, e.g. `20261209T110000Z-airflow`), so `monitoring.mon_pipeline_runs` shows a DAG run like a local `python -m pipeline`. A retried step records a new attempt under the same run id, and the monitoring views count the latest attempt, so a failure fixed by a retry does not mark the run failed (the earlier attempt stays in `mon_pipeline_issues`).
- **Schedule.** Daily at 08:00 Brasília time, no catch-up. The DAG starts paused; unpausing it after 08:00 starts that day's run right away (Airflow runs the latest missed slot), and a manual trigger made meanwhile waits for it. The plant-location loads (EPE, SIGA) change rarely and run on Mondays only; on other days the `is_location_day` check skips them and dbt builds on the locations already loaded. Trigger the DAG with `include_locations: true` to load them on any day.
- **Retries and timeouts.** Ingestion steps retry twice, 10 minutes apart (ONS downloads can fail transiently), with a 30-minute timeout. `dbt_build` does not retry (a failure is a data or model problem) and times out after an hour.
- **Alerts.** `check_alerts` runs even after a failed step (`trigger_rule="all_done"`) and runs `python -m pipeline.alerts <run id>`: alerts go to `logs/alerts.jsonl` and email as for a local run, and a critical alert fails the DAG run, so a failure shows red in the UI.
- **One writer.** The DAG runs one run and one task at a time, because DuckDB allows one writing process. Don't run the pipeline locally or with `docker compose run` while a DAG run is in progress.
- **Memory.** The task container caps DuckDB at 6 GB and Airflow needs about 1.5–2 GB, so give Docker Desktop at least 10–12 GB (Settings → Resources).
- **Local only.** The UI has no login (`SimpleAuthManager` with everyone as admin) and listens on `localhost` only. It is a local development setup, not a shared server.

---

## Run Log, Monitoring and Alerting

Every run is recorded, so when something breaks you can see which step or dbt node failed, when, and why, also after the terminal is closed.

| Where | What | Written by |
| ----- | ---- | ---------- |
| `ops.pipeline_runs` | one row per step execution: status, duration, rows loaded, error message | ingestion scripts and the pipeline runner ([pipeline/run_log.py](pipeline/run_log.py)) |
| `ops.dbt_results` | one row per dbt model, test, seed and snapshot: status, failures, message | dbt `on-run-end` hook ([macros/dbt_run_log.sql](macros/dbt_run_log.sql)) |
| `monitoring.mon_pipeline_runs` | one row per run: status, failed step, failed dbt nodes, counts | dbt view |
| `monitoring.mon_pipeline_issues` | every failed, skipped or warning step / dbt node, with its message | dbt view |
| `monitoring.mon_alerts` | one row per alert: the alert rules, evaluated over the run log | dbt view |
| `logs/alerts.jsonl` | every alert sent, one JSON object per line | alert check ([pipeline/alerts.py](pipeline/alerts.py)) |
| `logs/pipeline.log` | ingestion log lines, prefixed with the run id | Python logging (rotating file) |
| `logs/dbt.log` | dbt's own log | dbt |

Steps of one `python -m pipeline` run (or one Airflow DAG run) share a run id (`PIPELINE_RUN_ID`), so ingestion steps and dbt nodes can be joined. A step's status is `success`, `skipped` (optional source unreachable, or dry run), `failed` or `interrupted`; a step left `running` after its process ended was killed (e.g. out of memory). The run stops at the first failed step, prints a summary and exits with code 1.

```sql
-- Last runs and where they broke
select cod_run_id, dsc_run_type, dsc_run_status, dsc_failed_step, dsc_failed_dbt_nodes
from monitoring.mon_pipeline_runs
limit 10;

-- Why
select dsc_name, dsc_status, dsc_message
from monitoring.mon_pipeline_issues
where is_blocking and cod_run_id = '<run id>';

-- Everything since a given run: filter by start time, not by id
select dtm_run_started, cod_run_id, dsc_name, dsc_status, num_failures, dsc_message
from monitoring.mon_pipeline_issues
where dtm_run_started > (
    select dtm_run_started from monitoring.mon_pipeline_runs where cod_run_id = '<run id>'
)
  and dsc_run_type = 'pipeline'
order by dtm_run_started, is_blocking desc;
```

`dsc_run_type` is `pipeline` for `python -m pipeline` runs (locally, in Docker or as an Airflow DAG run, with time-based ids such as `20261212T180448Z-342c68`) and `dbt only` for plain dbt commands, whose run id is the dbt invocation id (a UUID). Ids of the two types do not sort together by time, so select runs by `dtm_run_started` (in both `mon_pipeline_runs` and `mon_pipeline_issues`).

### Alerting

At the end of every `python -m pipeline` run, [pipeline/alerts.py](pipeline/alerts.py) reads the alerts of that run from `monitoring.mon_alerts` and sends them to the pipeline log (ERROR for critical, WARNING for warning), to `logs/alerts.jsonl` and, when configured, by email; the run summary lists them too. The rules live in dbt, so they are documented and tested like any other model:

| Rule | Severity | Fires when |
| ---- | -------- | ---------- |
| `run_failed` | critical | a pipeline step or dbt node failed |
| `previous_run_unfinished` | critical | the run before this one never finished (killed or interrupted), so it could not alert itself |
| `new_dbt_warning` | warning | a dbt test warns that did not warn the last time it actually ran (skipped executions, e.g. after an upstream failure, are ignored), or its failing rows grew by more than `alert_warning_growth_pct` (dbt var, default 10%); warnings that grow with the data, such as missing values in each new load, do not alert every run |
| `stale_data` | warning | the latest generation hour is older than `alert_stale_data_hours` (dbt var, default 72) |

If the alerts cannot be read, an `alert_check_failed` alert is sent instead, so a broken check is not silent. Each channel is a function in `NOTIFIERS` that receives all the alerts of a run; a failing channel (e.g. the SMTP server is down) is logged and does not stop the others.

```bash
python -m pipeline.alerts             # check the latest run again (exit code 1 on critical alerts)
python -m pipeline.alerts <run id>    # check a given run
python -m pipeline.alerts --test-email   # send a test email with the current settings
```

#### Email

A run with alerts sends one email listing all of them, critical first, with a subject such as `[ons_data] CRITICAL run_failed: run <run id>` or `[ons_data] 2 alerts (1 critical): run <run id>`. A run without alerts sends nothing. Email is off until it is configured, so CI and fresh clones send nothing.

The credentials stay in a `KEY=value` file outside the repo (e.g. `~/secrets/ons_data.env`, never committed or copied into the Docker image), with the keys listed in [.env.example](.env.example). Only those email keys are read from it, so the file can hold other projects' secrets too. With Gmail, an account can send to itself:

1. Turn on 2-Step Verification for the Google account, then create an App Password at <https://myaccount.google.com/apppasswords>. Gmail's SMTP server does not accept the normal account password.
2. In the secrets file, set `EMAIL_TO` (comma-separated recipients) and `SMTP_PASSWORD` (the App Password). The SMTP login (`SMTP_USER`) and sender (`EMAIL_FROM`) default to the first recipient, and the server to `smtp.gmail.com:587` with STARTTLS (`SMTP_HOST`, `SMTP_PORT`; port 465 uses SSL).
3. `cp .env.example .env` and set `ALERT_SECRETS_FILE` to the file's absolute path. `.env` is git-ignored and holds only the path. The same keys can also be set in `.env` or the environment, which take precedence over the file.
4. `python -m pipeline.alerts --test-email`.

Local runs read `.env` through python-dotenv. The `pipeline` service of `docker-compose.yml` mounts the secrets file read-only into the container (without it, `.env.example`, which has no password, so email is off). For Airflow, set `ALERT_SECRETS_FILE` in `airflow/.env` too: the DAG mounts the file into the `check_alerts` container only, so Airflow never reads the credentials, and they are not stored in its database or shown in the UI.

---

### Grafana dashboards

[grafana/docker-compose.yml](grafana/docker-compose.yml) runs Grafana and a small Postgres database with two dashboards.

**ons_data pipeline monitoring** ([grafana/dashboards/pipeline_monitoring.json](grafana/dashboards/pipeline_monitoring.json), http://localhost:3000/d/ons-pipeline), the health of the process:

- **Health:** status of the last run, time since it ran, age of the latest ONS hour (red at the 72-hour `stale_data` threshold), alerts of the last run, failed runs in the time range, time since the last sync.
- **Runs:** every run, colored by status, with duration, failed step or dbt nodes, rows loaded and dbt warnings / errors.
- **Steps:** duration of each step per run, rows loaded per run.
- **dbt:** warnings and errors per run, slowest dbt nodes of the last build.
- **Alerts and issues:** the alerts (the same ones sent by email) and the steps or dbt nodes that broke, with their messages.

**ons_data current generation** ([grafana/dashboards/generation_current.json](grafana/dashboards/generation_current.json), http://localhost:3000/d/ons-generation), the current state of the data for operations, from `rpt_generation_current_map`:

- **Current state:** the latest hour published by ONS, total MW at that hour, how many entities are published for it (ONS publishes the latest day in parts) and the time of the last sync.
- **Generation map:** one point per generation entity, colored and sized by its MW: grey under 1 MW, then green (1–50, 50–200), yellow (200–1,000), orange (1,000–5,000) and red (5,000+). Plants without a coordinate sit at the center of their state.
- **By fuel type and table:** MW per fuel type, and every entity with its MW, load factor, last reported hour and hours behind.
- **Entities switch:** *Latest hour only* (default, the current state) or *All active entities* (each entity active in the last 7 days at its last reported hour).

```bash
docker compose -f grafana/docker-compose.yml up -d     # Grafana on http://localhost:3000
echo "MONITORING_DB_HOST=localhost" >> .env            # once: turn the sync on
python -m pipeline.monitoring_sync                     # first copy, without waiting for a run
```

**Why Postgres.** Grafana re-runs its queries on every refresh, and DuckDB allows one process to open the file while another writes: Grafana reading the DuckDB file would block the pipeline, or fail during a run. So at the end of every run the alert check copies the monitoring tables (`mon_pipeline_runs`, the step and dbt run logs, `mon_pipeline_issues`, `mon_alerts`, data freshness) into the Postgres schema `monitoring` and `rpt_generation_current_map` into `reporting`, a few thousand rows replaced in one transaction ([pipeline/monitoring_sync.py](pipeline/monitoring_sync.py), with DuckDB's `postgres` extension). DuckDB stays the warehouse; Postgres only serves the dashboard.

- **When it updates.** After every run: local, `docker compose run` and the Airflow `check_alerts` task (containers reach the database through `host.docker.internal`; for Airflow, also set `MONITORING_DB_HOST` in `airflow/.env`). A run in progress shows up when it ends. The dashboard refreshes every minute.
- **Never fails a run.** With `MONITORING_DB_HOST` empty the sync is off; if the stack is down, the sync logs a warning and the run goes on. "Last sync" shows when the copy last worked.
- **Provisioned as code.** The data source and the dashboards are files in `grafana/`, loaded at start-up; change a dashboard's JSON in the repo, not in the UI, then `docker compose -f grafana/docker-compose.yml restart grafana` (Grafana does not always notice a changed file on a Docker Desktop mount). Anonymous visitors can view; sign in as `admin` / `admin` to explore. Ports are bound to localhost: a local setup.

## CI/CD

GitHub Actions ([.github/workflows/ci.yml](.github/workflows/ci.yml)) runs on every pull request and push to `main`:

1. **Lint**: `ruff check` and `ruff format --check` on the Python code.
2. **dbt build on sample data**: `ci/load_fixtures.py` loads a small sample of the raw tables (`ci/fixtures/`, a few hundred generation rows covering every entity category, plant match path, an SCD2 version change and an ONS duplicate row) into a fresh DuckDB, then `dbt build` runs every seed, snapshot, model and test, `mf validate-configs` validates the semantic layer, and `ci/check_metrics.py` checks that metric values match the marts.
3. **Docker image**: the image is built and smoke-tested (`python -m pipeline --help`, `dbt parse` inside the container).
4. **Airflow DAG**: `ci/check_airflow_dag.py` loads the DAG in the `apache/airflow` image and checks for import errors, the task order and the one-run-at-a-time limits.
5. **Publish docs** (push to `main` only): the dbt documentation site is deployed to GitHub Pages.

Run the same checks locally:

```bash
pip install -r requirements-dev.txt
ruff check . && ruff format --check .
ONS_DB_PATH=data/ci.duckdb python ci/load_fixtures.py
ONS_DB_PATH=data/ci.duckdb DBT_PROFILES_DIR=ci dbt build
```

Regenerate the sample from a full local database with `python ci/make_fixtures.py`.

---

## Data Sources

**Source:** ONS Open Data. The data dictionaries are published with each dataset.

| Raw table               | Dataset                                   | Dictionary |
| ----------------------- | ----------------------------------------- | ---------- |
| `raw.generation`        | Geração por Usina em Base Horária         | [DicionarioDados_GeracaoPorUsina.pdf](https://ons-aws-prod-opendata.s3.amazonaws.com/dataset/geracao_usina_2_ho/DicionarioDados_GeracaoPorUsina.pdf) |
| `raw.modalidade_usina`  | Modalidade de Operação da Usina           | [DicionarioDados_Modalidade_Operacao_Usina.pdf](https://ons-aws-prod-opendata.s3.amazonaws.com/dataset/modalidade_usina/DicionarioDados_Modalidade_Operacao_Usina.pdf) |
| `raw.siga_empreendimentos` | ANEEL SIGA – Sistema de Informações de Geração (CEG, municipalities, coordinates) | [ANEEL open data](https://dadosabertos.aneel.gov.br/dataset/siga-sistema-de-informacoes-de-geracao-da-aneel) |
| `raw.epe_power_plants` | EPE WebMap – existing and planned power plants (CEG, coordinates) | [EPE WebMap](https://gisepeprd2.epe.gov.br/WebMapEPE/) |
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

```text
                 dim_time (hour)                       dim_date (day)
                      | dtm_power_generation = dtm_date     | dte_date
                      |                                     |
 fct_power_generation (entity x hour) --aggregated--> fct_power_generation_daily (entity x day)
          |                                                 |
          +---------- cod_generation_entity_version_key ----+
          v
 dim_generation_entity (SCD2: one row per version of a generation entity)
          | cod_plant_entity_key (individual plants only)
          v
 dim_production_plants (plant registry) --1:1--> dim_production_plant_locations (optional)
```

### Design decisions

| # | Decision | Why |
| - | -------- | --- |
| 1 | SCD2 versions only on analytical attributes (ids, plant type, fuel, operational modality, subsystem, state). The plant name is type 1: the latest name on every version. | 271 of 279 former versions were plant renames only (e.g. 'jorge lacerda iv' -> 'jorge lacerda c' -> 'u.jlacerda c'); every remaining version is a real change. |
| 2 | The generation dimension is `dim_generation_entity`. | A generation entity is not always a plant (clusters, small-plant groups, MMGD); the name matches the key `cod_generation_entity_key`. |
| 3 | One definition of "current": the latest hour published by ONS (not the wall clock). `rpt_generation_current` holds every entity at its last reported hour; the entity-level flag `is_last_hour_reported` (on `dim_generation_entity`, the reporting tables and the semantic layer) selects the entities that reported that hour; `is_generating` adds MW > 0. On the facts, `is_current_hour` / `is_current_day` mark the rows of that hour / day: an entity has a current row exactly when its `is_last_hour_reported` is true. | The former `fct_power_generation_current` table (only entities at the single latest hour) gave a second, conflicting definition. Entity-level, so filtering the fact keeps the whole history of active entities; the row-level fact flags give the current state without a separate table, and are recomputed on every (full) rebuild. |
| 4 | `dim_production_plants` keeps the full registry with `has_generation_data`. | Of 6,057 plants only 549 have their own generation series: ONS reports small Tipo II-C / Tipo III plants only inside aggregated entities and does not publish group membership. The registry is still useful for plant counts and authorized power. |
| 5 | Daily calendar `dim_date`, derived from `dim_time`. | Daily tables join one calendar instead of computing their own date columns; hourly and daily calendars share one definition. |
| 6 | Plant attributes (authorized power, ANEEL status) are type 1. | History of `modalidade_usina` exists only from the first snapshot (December 2026), so an SCD2 plant dimension would add no earlier history. Capacity factors use the current authorized power. |

### Fact: `fct_power_generation`

**Grain:** one generation entity per hour.

- `dtm_power_generation`
- `cod_generation_entity_version_key` → `dim_generation_entity`
- `cod_generation_entity_key`
- `val_power_generation` (MWmed), `is_val_power_generation_missing`, `is_val_power_generation_negative`
- `is_current_hour`: the row is at the latest hour published by ONS, the current state operations follows (e.g. if yesterday is published until 12:00, the 12:00 rows)

Join the dimension on **`cod_generation_entity_version_key`**. Joining on `cod_generation_entity_key` alone duplicates the rows of entities that have more than one version.

`fct_power_generation_daily` aggregates the fact to one generation entity per day (MWh, average and peak MW, hours reported / missing). It is the single definition of daily generation, used by `rpt_generation_daily`; join `dim_date` on `dte_date`. `is_current_day` marks the day of the latest published hour, usually partial (see `num_hours_reported`).

### Dimension: `dim_generation_entity` (SCD type 2)

One row per version of a generation entity. A new version starts when plant type, fuel type, operational modality, subsystem id, state id or identifiers change (decision 1). Versions are built with gaps-and-islands, so a change A → B → A produces three non-overlapping versions.

Main columns: `cod_generation_entity_version_key`, `cod_generation_entity_key`, `num_version`, descriptive attributes, `dsc_entity_category`, `is_aggregated_entity`, `is_forecast`, `cod_plant_entity_key`, `dsc_plant_match_method`, `dtm_valid_from`, `dtm_valid_to` (exclusive, NULL for the current version), `dtm_last_generation`, `is_current`.

Entity-level (type 1) columns have the same value on every version: `dsc_plant_name` (latest name) and `is_last_hour_reported` (the entity reported at the latest published hour).

### Generation Entity Key

`cod_generation_entity_key` is built by the `entity_key` macro, shared with the production plant models:

| Identifier availability | Key construction                         |
| ----------------------- | ---------------------------------------- |
| ONS + ANEEL             | ONS identifier + ANEEL identifier        |
| ONS only                | ONS identifier + normalized plant name   |
| ANEEL only              | ANEEL identifier + normalized plant name |
| Neither                 | Normalized plant name                    |

### Dimension: `dim_production_plants`

`modalidade_usina` has one record per plant × operation center × connection point × authorized power. The dimension is at plant grain (`cod_plant_entity_key`): operation centers and connection points are listed, authorized power is given as min/max, and `has_conflicting_attributes` flags plants whose records disagree. `has_generation_data` marks the plants matched to a generation entity, i.e. with their own generation series (decision 4). The record-level data is in `stg_production_plants`.

### Optional: `dim_production_plant_locations`

Plant coordinates, one row per located plant, kept apart from `dim_production_plants` so the main pipeline never depends on external portals. Left join it on `cod_plant_entity_key`; plants not listed are placed by `id_state` (aggregated generation entities have no plant and are always mapped by state).

- Sources, in priority order: **ANEEL SIGA** (official registry, also gives municipalities) and **EPE WebMap** (ArcGIS point layers of existing and planned plants). `dsc_location_source` says which one was used.
- Match by full CEG, then by CEG core (6 digits + check digit, only when unique in the source).
- Coordinates outside Brazil's bounding box are discarded; `has_state_mismatch` flags plants whose SIGA state differs from the ONS state.
- Coverage: `data_quality.dq_plant_location_coverage`. With EPE alone, about half of the plants in `modalidade_usina` are located, covering 92–100% of 2025 generation of individual plants per plant type.
- Both sources are optional: when a service is unreachable the ingestion logs a warning, keeps the previous load and exits successfully, recording the step as `skipped` (`--strict` to fail); a source never loaded is treated as empty (macro `optional_source`). `extract_siga --file <path>` loads a CSV downloaded in a browser. Skip the whole chain with `dbt build --exclude tag:plant_location`.
- ANEEL's open-data portal (`dadosabertos.aneel.gov.br`) times out or refuses connections from outside Brazil in our runs, so SIGA has never loaded automatically here and plants are located by EPE only. Download the SIGA CSV in a browser (or through a Brazilian connection) and load it with `--file`.

### Operating stage: `dim_generation_entity_operating_stage`

Which entities are generating, on standby, new, or stopped, derived from the generation history as of the latest published day. The source fields cannot answer it (investigated on the full database, December 2026):

- **ANEEL status** (`modalidade_usina.sts_aneel`) is `A` (Active) for 98.5% of plants, empty for 94 and `I` for 24; the documented `P`, `C` and `O` codes never appear. It exists only for individual plants: aggregated groups (Tipo II-C clusters, Tipo III small plants, MMGD), about 40% of recent generation, have none. Plants marked Active include plants that stopped generating years ago.
- **EPE phase** (`Existing` / `Planned`) lags: 20 plants listed as Planned already generate (14 in the last 30 days); `rpt_plant_locations.has_planned_phase_but_generates` flags them (warning test). The SIGA phase is not loaded (see above).
- **Effect on measurements:** 55 individual plants (6,154 MW) report hours but generated nothing for 6+ months (thermal backups waiting for dispatch, biomass plants, 11 hydro plants silent since 2022–2025). Their authorized power counts as unused capacity: they are 2.6% of the capacity-factor denominator and lower the recent capacity factor from 39.9% to 38.8%. Commissioning ramp-up (14 plants, 1,954 MW in the last year) changes it by less than 0.01 points.

| Stage | Rule (checked in order; days before the latest published day, dbt vars `operating_stage_*`) | In operation |
| ----- | ---- | ------------ |
| Not reporting | no record for 30 days (retired, renamed or merged entities) | no |
| Never generated | reports, never above zero | no |
| Commissioning | first generation within 90 days | yes |
| Generating | generated within 30 days | yes |
| Standby | last generation 30–365 days ago (e.g. thermal backup, biomass off-season) | yes |
| Inactive | reports, but no generation for 365 days or more | no |

`is_in_operation` is the filter for capacity factors (metric `capacity_factor_in_operation`). The stage is current: applied to older periods it describes the entity today, not then. It is in `rpt_generation_current`, `rpt_plant_locations` and the semantic layer (`current_generation_entity__operating_stage`).

### Calendars: `dim_time` and `dim_date`

`dim_time` is the hourly calendar covering the full years present in the fact; calendar year/month/quarter and ISO year/week are separate columns. It is also the time spine of the semantic layer. `dim_date` is the daily calendar (one row per day) derived from it, for the daily tables (decision 5).

---

## Semantic Layer and Reporting

Two ways to use the data without knowing how the tables join:

| Need | Use | Where |
| ---- | --- | ----- |
| BI tools and ad hoc analysis: every attribute on one table, no joins | `rpt_*` tables | `reporting` schema ([models/reporting/](models/reporting/)) |
| Metric questions: "generation by fuel type and month" | semantic layer (MetricFlow) | [models/semantic/](models/semantic/) |

### Reporting tables (`reporting` schema)

Wide tables with every attribute pre-joined (plant name and type, fuel, operational modality, entity category, subsystem, state, ANEEL status, authorized power). They share `cod_generation_entity_key`, so `rpt_plant_locations` joins to the other two for maps.

| Table | Grain | For |
| ----- | ----- | --- |
| `rpt_generation_daily` | generation entity × day (~3.6M rows instead of 88M hourly) | trends: daily MWh, average and peak MW, capacity factor, hours reported / missing; date, ISO week (`dte_week`, `num_week`), month and year columns |
| `rpt_generation_mix_daily` | day × fuel type × plant type × subsystem × state × entity category (~1M rows) | dashboards: the daily generation mix with additive measures only (MWh, capacity factor numerator and denominator, entities, hours reported / missing), small enough to export to a file |
| `rpt_generation_current` | generation entity that reported in the last 7 days | operations: MW and load factor at each entity's last reported hour, whether that is the latest published hour (`is_last_hour_reported`), how many hours it lags (`num_hours_behind`) and whether it is producing (`is_generating`) |
| `rpt_plant_locations` | generation entity (current version) | maps: coordinates of individual plants (ANEEL SIGA / EPE WebMap); others, including aggregated groups, placed by state (`dsc_location_precision`); operating stage |
| `rpt_generation_current_map` | generation entity of `rpt_generation_current` | the current-generation map: `rpt_generation_current` with a point for every entity, the plant coordinate or the center of its state (seed `brazil_state_centroids`); feeds the Grafana current generation dashboard |

Notes:

- `rpt_generation_daily` takes attributes from the dimension version valid at the last reported hour of the day; `dq_assert_rpt_generation_daily_matches_fact` checks that daily totals match the hourly fact for every year, and `dq_assert_rpt_generation_mix_daily_matches_daily` checks the mix against the daily table.
- Compute ratios in the BI tool from sums, e.g. capacity factor = `SUM(val_plant_generation_mwh) / SUM(val_capacity_mwh)` on `rpt_generation_mix_daily`, never as an average of row-level ratios.
- ONS publishes the latest day in parts (e.g. 243 of 692 entities first). `rpt_generation_current` keeps entities that have not reported the latest hour yet, flagged with `is_last_hour_reported = false` and `num_hours_behind`, instead of dropping them. Active, producing entities: `is_last_hour_reported and is_generating`. "Latest" is the latest hour published by ONS, not the wall clock.
- Plant attributes (ANEEL status, authorized power) and the operating stage (`dsc_operating_stage`, `is_in_operation`, in `rpt_generation_current` and `rpt_plant_locations`) are current values.
- `rpt_plant_locations` and `rpt_generation_current_map` are part of the optional location chain (`--exclude tag:plant_location` skips them; the sync then skips the map table).

### Semantic layer

Semantic models declare how the marts join and what can be aggregated; MetricFlow writes the SQL, including the SCD2 version join:

```text
generation (fct_power_generation)
   --generation_entity-->  generation_entities (dim_generation_entity)
                              --production_plant-->  production_plants (dim_production_plants)
   --current_generation_entity-->  generation_entity_stages (dim_generation_entity_operating_stage)
```

The `generation_entity` entity joins on the version key, so `generation_entity__fuel_type` is the fuel type valid at each hour; the entity id is `generation_entity__sk_generation_entity`.

| Metric | Definition |
| ------ | ---------- |
| `total_generation_mwh` | energy generated (MWh), as published by ONS |
| `average_generation_mw` | total MWh / hours with a value (zero included): average power of the selected slice |
| `average_generation_mw_when_generating` | total MWh / hours above zero: average output while producing (differs for solar and dispatched thermal) |
| `capacity_factor` | generation / (authorized power x hours with a value), matched individual plants only; same definition as `val_capacity_factor` in `rpt_generation_daily` |
| `capacity_factor_in_operation` | `capacity_factor` for plants that can still generate today (operating stage Commissioning, Generating or Standby): inactive plants that still report hours do not count as unused capacity; the stage is current, so use it for recent periods |
| `reporting_entities` | distinct generation entities with records |
| `missing_value_share` | hourly records without a value / all hourly records |
| `hours_with_value`, `hours_generating`, `plant_generation_mwh`, `capacity_mwh`, `generation_records`, `missing_value_records` | base metrics of the ratios above |

Every metric can be grouped by `metric_time` (hour to year) and by any dimension of the generation entity (`plant_type`, `fuel_type`, `subsystem_name`, `state_name`, `entity_category`, ...) or of the matched plant (`aneel_status`, `has_generation_data`, ...), and by the entity's current operating stage (`current_generation_entity__operating_stage`, `current_generation_entity__is_in_operation`).

Saved queries ([_saved_queries.yml](models/semantic/_saved_queries.yml)) define the standard stakeholder questions once:

| Saved query | Question |
| ----------- | -------- |
| `daily_generation_by_subsystem` | energy and average MW per day and subsystem |
| `monthly_generation_by_fuel_type` | generation mix and capacity factor (all plants and plants in operation) per month |
| `daily_data_completeness` | records, missing values and reporting entities per day |
| `current_generation_by_subsystem` | MW and reporting entities per subsystem at the latest published hour (`generation_observation__is_current_hour`) |

```bash
pip install -r requirements-dev.txt     # includes dbt-metricflow
mf validate-configs
mf list metrics
mf query --saved-query monthly_generation_by_fuel_type
mf query --metrics total_generation_mwh,average_generation_mw \
         --group-by metric_time__month,generation_entity__fuel_type \
         --order metric_time__month
mf query --metrics capacity_factor \
         --group-by generation_entity__production_plant__aneel_status \
         --explain                       # show the generated SQL
mf query --metrics capacity_factor,capacity_factor_in_operation \
         --group-by metric_time__month,current_generation_entity__operating_stage
```

The definitions are dbt Semantic Layer YAML: locally they are queried with the MetricFlow CLI; serving them to BI tools through the Semantic Layer APIs requires dbt Cloud. CI runs `mf validate-configs` against the sample build, then [ci/check_metrics.py](ci/check_metrics.py) compares metric values by day with the marts (total MWh, records, missing records and reporting entities with `fct_power_generation_daily`; capacity factor with `rpt_generation_daily`), so metric and table definitions cannot drift apart.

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

Warnings (source deviations from the dictionary, kept and monitored):

- Missing generation values (dictionary: never null).
- Negative generation values (dictionary: never negative).
- Missing CEG in `modalidade_usina` (dictionary: never null).
- Exact duplicate rows published by ONS (e.g. plant RJUSSC, twice per hour in the November and December 2026 files). `stg_power_generation` keeps each row once and flags it (`is_source_duplicate`, `num_source_rows`); `raw.generation` keeps the file as published. Rows sharing entity and hour with *different* values are never merged: the uniqueness tests still fail on them.

Source freshness on `raw.generation`: warn after 45 days, error after 90.

Monitoring views in the `data_quality` schema (tag `data_quality`): reconciliation between sources, ID completeness, hourly value completeness and source duplicate rows (`dq_source_duplicate_rows`).

---

## Project Structure

```text
ons_data/
├── .github/workflows/    # CI/CD (lint, dbt build on sample data, Docker image, Airflow DAG, docs to GitHub Pages)
├── airflow/              # Airflow 3 Compose stack and the ons_pipeline DAG
├── ci/                   # CI dbt profile, raw-data sample (fixtures), metric and DAG checks
├── docker/               # dbt profile used inside the Docker image
├── data/                 # local DuckDB database (not committed)
├── ingestion/            # Python ingestion (ONS S3 incremental loads; optional ANEEL/EPE locations)
├── pipeline/             # pipeline runner (python -m pipeline), run log, alerts and Grafana sync
├── grafana/              # Grafana + Postgres Compose stack, provisioned pipeline monitoring and current generation dashboards
├── macros/               # entity_key, clean_id, optional_source, generate_schema_name, dbt_run_log
├── models/
│   ├── docs/             # doc blocks: overview page and shared column definitions
│   ├── staging/
│   ├── intermediate/
│   ├── marts/
│   ├── reporting/        # wide, pre-joined tables for BI and operations (rpt_*)
│   ├── semantic/         # semantic models and metrics (MetricFlow)
│   ├── monitoring/       # pipeline run history and alert rules (mon_pipeline_runs, mon_pipeline_issues, mon_alerts)
│   └── data_quality/
├── seeds/                # aneel_status, ons_operational_modalities, brazil_state_centroids
├── snapshots/            # snp_modalidade_usina
├── tests/                # singular data tests
├── analyses/
├── dbt_project.yml
├── Dockerfile            # image of the whole pipeline
├── docker-compose.yml    # pipeline and docs services, data/logs mounted
├── .env.example          # alert email settings (copy to .env, git-ignored)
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
- CI/CD: lint and full dbt build on sample data for every change; dbt docs published to GitHub Pages.
- Pipeline runner with a run log: every ingestion step and dbt node recorded, with monitoring views showing where a run broke.
- Semantic layer (MetricFlow metrics over the star schema) and reporting tables for BI and operations (daily, current, plant locations).
- Data model review: entity-level SCD2 attributes, one "current" definition, daily calendar, documented design decisions.
- Semantic layer review: capacity factor, saved queries, and a CI check that metric values match the marts.
- Alerting on failed or unfinished runs, new dbt warnings and stale data (log, `logs/alerts.jsonl` and email).
- Docker image and Compose services for the pipeline and dbt docs, built and smoke-tested in CI.
- Airflow orchestration: a daily DAG running each step in the Docker image, one pipeline run id per DAG run, retries counted by latest attempt, alerts checked at the end.
- Operating stage of each generation entity, derived from its generation history (the ANEEL status and EPE phase do not separate it), with a capacity factor for plants in operation.
- Grafana pipeline monitoring dashboard (runs, step durations, dbt results, alerts, data freshness), fed from Postgres after every run and declared as a dbt exposure.
- Current state of the data: `is_current_hour` / `is_current_day` flags on the facts, and a Grafana current generation dashboard (plant map colored by MW, by fuel type, table) for the operations team.

## Project Goal

Build a reproducible and maintainable pipeline that transforms public electricity generation data into reliable analytical datasets, with a focus on data quality, dimensional modeling, and automation.
