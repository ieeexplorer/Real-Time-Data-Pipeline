# Real-Time Data Pipeline

A lightweight Python ETL pipeline that ingests live weather JSON from Open-Meteo every few minutes, validates key fields, logs issues, and stores cleaned records in SQLite.

## What This Version Improves

- Cached geocoding to avoid repeated coordinate lookups
- Retry logic with exponential backoff for transient API failures
- Configurable runtime values via CLI flags or environment variables
- Pydantic schema validation and environment-aware settings
- Idempotent UPSERT writes and dead-letter queue for failed payloads
- Better operational reliability with JSON structured logging and graceful shutdown
- Simple quality checks for nulls and duplicate rows with run metrics in logs
- Parallel ingestion mode for multiple cities
- Prometheus metrics endpoint for monitoring
- Incremental backfill with `--backfill-days`
- Unit tests for key pipeline components
- CI workflow with test + Docker build checks
- Dockerized execution and optional Streamlit dashboard

## Project Structure

```text
real_time_data_pipeline/
├── main.py
├── metrics.py
├── quality_report.py
├── dashboard.py
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── .github/
│   └── workflows/
│       └── ci.yml
├── tests/
│   └── test_pipeline.py
└── README.md
```

## Install

```bash
pip install -r requirements.txt
```

## Run

Run continuously (default: every 300 seconds):

```bash
python main.py --city London --interval 300
```

Run one ETL cycle for quick testing:

```bash
python main.py --city London --once
```

Both `--poll-seconds` and `--run-once` are still supported as aliases.

Run multiple cities sequentially:

```bash
python main.py --cities London Paris Tokyo --once
```

Run multiple cities in parallel:

```bash
python main.py --cities London Paris Tokyo --parallel --once
python main.py --cities London Paris Tokyo --parallel
```

Run with backfill for the previous 7 days before entering live mode:

```bash
python main.py --cities London Paris --parallel --backfill-days 7
```

## Optional Environment Variables

- `CITY_NAME` (default: `London`)
- `POLL_INTERVAL_SECONDS` (default: `300`)
- `REQUEST_TIMEOUT_SECONDS` (default: `30`)
- `DB_PATH` (default: `weather_pipeline.db`)
- `LOG_PATH` (default: `pipeline.log`)
- `ENV` (`development` or `production`)
- `LOG_LEVEL` (optional override)
- `METRICS_PORT` (default: `8000`)
- `SLACK_WEBHOOK_URL` (optional alerting)

If `python-dotenv` is installed and a `.env` file exists, environment values are loaded automatically. The pipeline also works without `python-dotenv`.

## Metrics

Prometheus endpoint:

```text
http://localhost:8000/metrics
```

## Run Tests

```bash
pytest tests/
```

## Dashboard

```bash
streamlit run dashboard.py
```

## Data Quality Report

```bash
python quality_report.py --db-path weather_pipeline.db
```

## Docker

```bash
docker compose up -d --build
```

## Output

- `weather_pipeline.db`: SQLite database with ingested records
- `pipeline.log`: pipeline logs (file + console)

## Example SQL Query

```sql
SELECT city, observation_time, temperature_c, humidity_pct
FROM weather_data
ORDER BY id DESC
LIMIT 10;
```

## CV Bullet

Built a Python ETL pipeline that ingests weather JSON from a public REST API every 5 minutes, validates schema, logs failures, handles duplicates/nulls, and stores cleaned timestamped records in SQLite.
