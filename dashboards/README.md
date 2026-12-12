# Dashboards (Tableau Public and Grafana)

Three Tableau dashboards are built on the `reporting` tables and published to Tableau Public; pipeline health is a Grafana dashboard on the `monitoring` tables. Each one is declared as a dbt **exposure** ([models/exposures.yml](../models/exposures.yml)), so dbt docs shows which models feed it, and `dbt build -s +exposure:<name>` rebuilds and tests everything a dashboard uses.

| Exposure | Dashboard | Tables |
| -------- | --------- | ------ |
| `operations_current` | Operations: current generation | `rpt_generation_current`, `rpt_plant_locations` |
| `generation_trends` | Generation trends | `rpt_generation_mix_daily` |
| `pipeline_health` | Pipeline health (Grafana, http://localhost:3000) | `mon_pipeline_runs`, `mon_pipeline_issues`, `mon_alerts` (copied to Postgres after each run) |
| `plant_map` | Plant map | `rpt_plant_locations` |

After you publish a workbook to Tableau Public, add its URL to the exposure's `url` and raise `maturity` from `low` to `medium`.

## Connecting Tableau to the data

### Tableau Public (free)

Tableau Public (the free desktop edition) connects to files, not to database drivers, so it uses path B (CSV files). Workbooks are saved to your Tableau Public profile, which gives each one a public URL: the URL to put in the exposure.

- Everything published is public, workbook and data. ONS, EPE and ANEEL data are open data, so the three reporting dashboards can be published; pipeline health stays in Grafana.
- Data is stored as an extract in the published workbook, and Tableau Public limits the rows per data source (15 million at the time of writing). The exported files are far below it (`rpt_generation_mix_daily` is about 1M rows).
- To update a published dashboard: re-run the export after a pipeline run, refresh the data sources in Tableau Public, and save to your profile again.

### Path A: direct connection (JDBC)

Use this path if your Tableau edition shows **Connect → To a Server → More… → Other Databases (JDBC)** (Tableau Desktop, not Tableau Public).

1. Download the DuckDB JDBC driver (`duckdb_jdbc-<version>.jar`, from Maven Central, `org.duckdb:duckdb_jdbc`). Use the same DuckDB version as the project.
2. Copy the jar to `~/Library/Tableau/Drivers` (macOS) or `C:\Program Files\Tableau\Drivers` (Windows), then restart Tableau.
3. Connect with **Other Databases (JDBC)**:
   - URL: `jdbc:duckdb:/<absolute path>/ons_data/data/ons_data.duckdb`
   - Dialect: SQL92
   - Properties: `duckdb.read_only=true`
4. Pick the tables from the `reporting` schema, and set the data source to **Extract**.

DuckDB allows one process to write to the file, *or* several processes to read it, not both at once. A live Tableau connection, even a read-only one, blocks the pipeline. Work from the extract, and close the workbook or its live connection before running `python -m pipeline`. After the run, refresh the extract.

### Path B: CSV files (any edition)

Every Tableau edition, including the free ones, reads text files.

```bash
python dashboards/export_for_tableau.py
```

The script writes `dashboards/data/<table>.csv` for every Tableau dashboard table (the `reporting` tables; the monitoring tables are not exported, they are shown in Grafana). The folder is git-ignored. The script opens the database read-only for a few seconds only. In Tableau, use **Connect → To a File → Text file**. Re-run the script after each pipeline run, then refresh the data sources.

The generation trends dashboard uses `rpt_generation_mix_daily` (about 1M rows) rather than `rpt_generation_daily` (3.7M rows, one per entity and day), so the file stays a manageable size.

## Dashboard specs

The rules below hold for every dashboard:
- Ratios are computed as `SUM(numerator) / SUM(denominator)` in Tableau calculated fields, never as an average of row-level ratios.
- Times are Brasília local time.

### 1. Operations: current generation (`operations_current`)

For: operations staff. Answers "what is generating right now, and who hasn't reported yet?"

Data: `rpt_generation_current`, one row per entity at its last reported hour. Join `rpt_plant_locations` on `cod_generation_entity_key` only if you add a map.

- **KPI tiles:**
  - `MAX(dtm_latest_hour)`: latest published hour.
  - Total MW: `SUM(val_generation_mw)` with `is_last_hour_reported = true`.
  - Entities reporting: `COUNTD(cod_generation_entity_key)` with `is_last_hour_reported`.
  - Entities lagging: `is_last_hour_reported = false`.
- **Bar chart:** MW by `dsc_fuel_type`, coloured by `dsc_subsystem_name`, filtered to `is_last_hour_reported and is_generating`.
- **Table of lagging entities:**
  - Columns: `dsc_plant_name`, `dsc_subsystem_name`, `dtm_last_reported_hour`, `num_hours_behind`.
  - Sort by `num_hours_behind`, descending.
- **Table of top producers:**
  - Columns: `dsc_plant_name`, `val_generation_mw`, `val_load_factor`.
  - `val_load_factor` is only present for matched individual plants.
- **Filters:** `dsc_subsystem_name`, `dsc_state_name`, `dsc_fuel_type`, `dsc_entity_category`.

### 2. Generation trends (`generation_trends`)

For: analysts and management. Answers "how is the generation mix changing?"

Data: `rpt_generation_mix_daily`.

- **Calculated fields:**
  - `Capacity factor = SUM([val_plant_generation_mwh]) / SUM([val_capacity_mwh])`. This covers matched individual plants only; label it so in the dashboard.
  - `Share missing = SUM([num_hours_missing]) / SUM([num_hours_reported])`.
  - `Fuel share = SUM([val_generation_mwh]) / TOTAL(SUM([val_generation_mwh]))`.
- **Line or area chart:** `SUM(val_generation_mwh)` by `dte_month` (or `dte_week` / `dte_date`, through a date-level parameter), stacked by `dsc_fuel_type`.
- **100% stacked bar:** fuel share by `num_year`.
- **Capacity factor:** by `dsc_plant_type` over `dte_month`.
- **Highlight table:** generation by `dsc_subsystem_name` × `num_year`.
- **Data completeness:** a line of share missing by `dte_date`. Spikes mean ONS has not completed the data yet.
- **Filters:** date range on `dte_date`, plus `dsc_subsystem_name`, `dsc_state_name`, `dsc_fuel_type`, `dsc_plant_type` and `dsc_entity_category`.

### 3. Pipeline health (`pipeline_health`): Grafana

Pipeline health is a Grafana dashboard, not a Tableau workbook: it refreshes every minute, runs next to the pipeline, and run logs do not belong on a public site. See [grafana/](../grafana/docker-compose.yml) and the README section "Grafana dashboard".

### 4. Plant map (`plant_map`)

For: anyone exploring where generation comes from.

Data: `rpt_plant_locations`, one row per generation entity.

- **Point map:**
  - Position: `val_latitude` / `val_longitude`. Set their geographic roles to Latitude and Longitude.
  - Size: `val_authorized_power_mw`.
  - Colour: `dsc_fuel_type`.
  - Shape or opacity: `is_last_hour_reported` (currently reporting or not).
- **Location precision:** only rows with `dsc_location_precision = 'Coordinate'` have coordinates (526 of 1,544 entities in December 2026). The others, mostly aggregated groups, have only a state (`'State'`). Show them on a second, filled map by `dsc_state_name` (geographic role: State/Province, country Brazil), sized or coloured by `SUM(val_authorized_power_mw)` or entity count. Put `dsc_location_source` in the tooltip.
- **Tooltip:** `dsc_plant_name`, `dsc_plant_type`, `dsc_fuel_type`, `val_authorized_power_mw`, `dsc_aneel_status`, `dsc_municipalities`, `dtm_last_generation`.
- **Filters:** `dsc_fuel_type`, `dsc_subsystem_name`, `dsc_state_name`, `dsc_aneel_status`, `is_last_hour_reported`.

`rpt_plant_locations` belongs to the optional location chain (`tag:plant_location`). Coordinates come from the EPE / SIGA location loads, so build that chain before using this dashboard.
