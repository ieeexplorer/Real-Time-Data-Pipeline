# Real-Time Weather Data Pipeline

Production-minded Python ETL project that ingests weather data from Open-Meteo, validates and stores records in SQLite, exposes Prometheus metrics, and provides a Streamlit dashboard for quick operational visibility.

## Highlights

- Robust API ingestion with retry/backoff
- Pydantic schema validation for incoming records
- Idempotent SQLite writes via UPSERT
- Dead-letter queue for failed payloads
- Prometheus metrics for success/failure and latency
- Optional multi-city parallel ingestion
- Optional historical backfill mode
- Unit tests and CI checks
- Docker and Docker Compose support

## Architecture

1. Resolve city coordinates through Open-Meteo geocoding.
2. Pull current weather (or historical hourly data for backfill).
3. Validate and normalize payload into a typed record.
4. Upsert into SQLite and emit metrics/logs.
5. Surface data through quality report and Streamlit dashboard.

## Repository Layout

```text
.
├── main.py                  # ETL pipeline entrypoint
├── metrics.py               # Prometheus metrics definitions
├── quality_report.py        # Data quality summary utility
├── dashboard.py             # Streamlit dashboard
├── tests/
│   └── test_pipeline.py     # Unit tests
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── pyproject.toml           # Tooling and project metadata
├── .env.example             # Example environment config
└── .github/workflows/ci.yml
```

## Quick Start

### 1. Install dependencies

```bash
python -m pip install --upgrade pip
pip install -r requirements.txt
```

### 2. Configure environment (optional)

```bash
cp .env.example .env
```

### 3. Run one ingestion cycle

```bash
python main.py --city London --once
```

### 4. Run continuously

```bash
python main.py --cities London Paris --parallel --interval 300
```

## Configuration

CLI flags override environment values. Supported environment variables:

- CITY_NAME (default: London)
- POLL_INTERVAL_SECONDS (default: 300)
- REQUEST_TIMEOUT_SECONDS (default: 30)
- DB_PATH (default: weather_pipeline.db)
- LOG_PATH (default: pipeline.log)
- ENV (development or production)
- LOG_LEVEL (optional override)
- METRICS_PORT (default: 8000)
- SLACK_WEBHOOK_URL (optional)

Useful CLI options:

- --city and --cities
- --parallel
- --interval / --poll-seconds
- --timeout-seconds
- --backfill-days
- --once / --run-once

## Run Supporting Tools

### Tests

```bash
pytest -q
```

### Data quality report

```bash
python quality_report.py --db-path weather_pipeline.db
```

### Dashboard

```bash
streamlit run dashboard.py
```

### Metrics endpoint

After the pipeline starts, Prometheus metrics are available at:

```text
http://localhost:8000/metrics
```

## Docker

Run pipeline + dashboard with Compose:

```bash
docker compose up -d --build
```

## Portfolio Notes

This project demonstrates practical data engineering fundamentals:

- resilient ingestion from external APIs
- data validation and quality controls
- operational observability (logs + metrics)
- reproducible local/dev workflows
- automated testing and CI
