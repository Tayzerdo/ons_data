# Image of the ons_data pipeline: Python ingestion, dbt (DuckDB) and the
# MetricFlow CLI. The DuckDB file, logs and Tableau exports are not in the
# image: mount data/, logs/ and dashboards/data/ (see docker-compose.yml).
FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    DBT_PROFILES_DIR=/app/docker \
    ONS_DB_PATH=/app/data/ons_data.duckdb

WORKDIR /app

# Dependencies first, so code changes do not reinstall them.
# requirements-dev.txt = requirements.txt + MetricFlow CLI (mf) + ruff.
COPY requirements.txt requirements-dev.txt ./
RUN pip install -r requirements-dev.txt

# dbt packages (dbt_utils), installed at build time so runs need no download.
COPY dbt_project.yml packages.yml package-lock.yml ./
RUN dbt deps

COPY . .

# Run as a non-root user; data/, logs/ and dashboards/data/ are written at
# runtime (usually bind mounts).
# /tmp/duckdb is DuckDB's spill directory (docker/profiles.yml); created here,
# owned by app, so the named volume mounted on it inherits that owner.
RUN useradd --create-home --uid 1000 app \
    && mkdir -p data logs dashboards/data target /tmp/duckdb \
    && chown -R app:app /app /tmp/duckdb
USER app

# DuckDB's postgres extension, for the Grafana monitoring sync (pipeline/monitoring_sync.py)
RUN python -c "import duckdb; duckdb.sql('INSTALL postgres')"

# Default: the whole pipeline (ingestion, dbt build, alert check).
# Any other command: docker compose run --rm pipeline <command>
CMD ["python", "-m", "pipeline"]
