# Pacific Weather ETL Pipeline

A batch ETL pipeline that pulls daily weather data for four Pacific cities (Suva, Nadi, Apia, Nuku'alofa) from the free [Open-Meteo API](https://open-meteo.com/), cleans it, and loads it into a PostgreSQL data warehouse organised as a star schema. It finishes with automated data quality checks. Built with Python and Docker.

## Architecture

```mermaid
flowchart LR
  A[Open-Meteo API] --> B[extract.py]
  B --> C[(raw)]
  C --> D[transform.py]
  D --> E[(staging)]
  E --> F[load.py]
  F --> G[(marts: star schema)]
  G --> H[quality.py]
```

| Step | Script | What it does |
|---|---|---|
| Extract | `src/extract.py` | Calls the API with timeouts and retries (exponential backoff) and stores the raw JSON in `raw.weather_api_response` |
| Transform | `src/transform.py` | Flattens the JSON, fixes types, removes duplicates, and upserts into `staging.weather_daily` |
| Load | `src/load.py` | Upserts from staging into the star schema (`fact_weather_daily`, `dim_city`, `dim_date`) |
| Quality | `src/quality.py` | Runs 7 SQL checks and exits with a failure code if any fail |

## Tech stack

Python, pandas, requests, psycopg2, tenacity, pytest, PostgreSQL 16, Docker Compose.

## Data model

- `raw.weather_api_response`: the untouched API response (JSONB) with a fetch timestamp
- `staging.weather_daily`: one cleaned row per city per day
- `marts.dim_city`: city dimension with surrogate key
- `marts.dim_date`: date dimension (2020 to 2030)
- `marts.fact_weather_daily`: max/min temperature and rainfall. Grain: one row per city per day. Primary key `(city_key, date_key)`

## How to run

Requires Docker Desktop and Python 3.11+.

```
# 1. Start PostgreSQL (the schema is created automatically on first start)
docker compose up -d

# 2. Create a virtual environment and install dependencies
python -m venv .venv
.venv/Scripts/activate
pip install -r requirements.txt

# 3. Run the pipeline
python -m src.extract
python -m src.transform
python -m src.load
python -m src.quality

# 4. Run the tests
python -m pytest
```

On macOS or Linux, activate the environment with `source .venv/bin/activate`.

Database settings are read from the environment (`DB_HOST`, `DB_PORT`, `DB_NAME`, `DB_USER`, `DB_PASSWORD`) with local defaults. The password in `docker-compose.yml` is for local development only.

## Design decisions

- **Three layers (raw, staging, marts).** Raw data is kept exactly as received, so a transform bug can be fixed and rebuilt without calling the API again.
- **Idempotent loads.** Staging and the fact table use `INSERT ... ON CONFLICT DO UPDATE`, so re-running never creates duplicates. This also lets newer values overwrite recent days that the API revises.
- **Surrogate keys and a date dimension** keep joins fast and the model stable.
- **Fail loudly.** Errors roll back the transaction and exit non-zero, so a scheduler would flag the run.
- **Pure transform logic.** `flatten_payload` has no database dependency, which makes it easy to unit test.

## Data quality checks

Each check counts bad rows (zero means pass): fact table not empty, no null temperatures, temperatures between -10 and 50 C, minimum never above maximum, rainfall between 0 and 1000 mm, every city has data from the last 2 days, and every staged row reached the fact table.

## Screenshots

![Full pipeline run](docs/screenshots/pipeline-run.png)
![Warehouse query](docs/screenshots/warehouse-query.png)
![Tests passing](docs/screenshots/tests-passing.png)
![Quality checks](docs/screenshots/quality-checks.png)
![Row count unchanged after re-run](docs/screenshots/idempotency-count.png)

## Project structure

```
.
├── docker-compose.yml
├── requirements.txt
├── sql/schema.sql
├── src/
│   ├── extract.py
│   ├── transform.py
│   ├── load.py
│   └── quality.py
├── tests/test_transform.py
└── docs/screenshots/
```

## What I learned and future work

- Designing a layered warehouse and a star schema, and making loads idempotent.
- Debugging Docker, WSL and Windows setup problems.
- Next: schedule the pipeline with Airflow, backfill historical data, add a dashboard, and build a companion real-time streaming project with Kafka.
