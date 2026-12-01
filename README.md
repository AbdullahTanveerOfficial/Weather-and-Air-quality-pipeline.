# Pakistan Weather and Air Quality Pipeline

    Open-Meteo APIs -> SeaweedFS (raw JSON) -> PySpark (Parquet) -> quality gate
      -> PostgreSQL -> Metabase          (orchestrated by Airflow)

Python (boto3) moves files between the lake and Spark's temporary local storage,
and psycopg2 loads PostgreSQL, so no extra Spark connector JARs are needed.

## Requirements
- Docker Desktop (or Docker Engine with the Compose v2 plugin)
- About 8 GB RAM available to Docker is a comfortable target (estimate), plus about 10 GB free disk
- Internet access. No API key needed.
- Free ports: 3000, 8080, 8333, 5433

## Run
Run these from this folder.

    docker compose up -d --build
    docker compose ps

Open Airflow at http://localhost:8080 (no login, local use only).
Unpause and trigger the DAG:

    docker compose exec airflow-scheduler airflow dags unpause weather_pipeline
    docker compose exec airflow-scheduler airflow dags trigger weather_pipeline

For a specific day, use "Trigger" in the UI and set `day`. Or run the scripts directly:

    docker compose exec airflow-scheduler bash -c 'for s in ingest transform quality load; do python /opt/airflow/src/$s.py 2026-11-29 || exit 1; done'

Check the data:

    docker compose exec warehouse psql -U de -d warehouse -c "SELECT count(*) FROM fact_hourly;"

One day should give 144 rows. Unpausing may also start a scheduled run, so the
total can be higher if more than one date has been loaded.

## Dashboard (set up by hand)
1. Open http://localhost:3000 and create your account.
2. Add a PostgreSQL database: host `warehouse`, port `5432`, database `warehouse`,
   user `de`, password `de_local`.
3. Create questions from `sql/dashboard_queries.sql` and add them to a dashboard.

## Tests, logs, stop
    docker compose run --rm --no-deps -v "./tests:/opt/airflow/tests" airflow-scheduler bash -c "pip install -q pytest && cd /opt/airflow && python -m pytest -q tests"
    docker compose logs -f airflow-scheduler
    docker compose down        # stop, keep data
    docker compose down -v     # stop and DELETE all data

## Notes
- Local development setup only: simple passwords, no Airflow login, unauthenticated lake.
- `seaweedfs:latest` and `metabase:latest` should be pinned once your setup works.
- Data are model estimates, not local sensor readings.
- Weather data by [Open-Meteo.com](https://open-meteo.com/) (CC BY 4.0). Free API is for non-commercial use.
