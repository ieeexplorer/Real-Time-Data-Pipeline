"""Real-time weather ETL pipeline.

This module ingests weather data from Open-Meteo, validates and stores records,
and exposes Prometheus metrics for operational monitoring.
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import json
import logging
import signal
import sqlite3
import sys
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import requests
from pydantic import BaseModel, Field, ValidationError, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

try:
    # Newer python-json-logger exposes JsonFormatter under pythonjsonlogger.json
    from pythonjsonlogger import json as json_log_formatter
except ImportError:  # pragma: no cover
    # Older versions expose JsonFormatter under pythonjsonlogger.jsonlogger
    from pythonjsonlogger import jsonlogger as json_log_formatter

from metrics import ingestion_duration, ingestion_total, last_success, start_metrics_server

GEOCODING_URL = "https://geocoding-api.open-meteo.com/v1/search"
FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
SOURCE_NAME = "open-meteo"

_coord_cache: dict[str, tuple[float, float]] = {}


class Settings(BaseSettings):
    city_name: str = "London"
    poll_interval_seconds: int = 300
    request_timeout_seconds: int = 30
    db_path: Path = Path("weather_pipeline.db")
    log_path: Path = Path("pipeline.log")
    env: str = "development"
    log_level: str | None = None
    metrics_port: int = 8000
    slack_webhook_url: str | None = None

    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8")


class WeatherRecord(BaseModel):
    city: str
    latitude: float = Field(ge=-90, le=90)
    longitude: float = Field(ge=-180, le=180)
    observation_time: datetime
    temperature_c: float | None = Field(default=None, ge=-50, le=60)
    humidity_pct: float | None = Field(default=None, ge=0, le=100)
    wind_speed_kmh: float | None = Field(default=None, ge=0)
    precipitation_mm: float | None = Field(default=None, ge=0)
    cloud_cover_pct: float | None = Field(default=None, ge=0, le=100)
    ingested_at_utc: datetime
    source: str = SOURCE_NAME

    @field_validator("observation_time", "ingested_at_utc", mode="before")
    @classmethod
    def parse_datetime(cls, value: Any) -> datetime:
        if isinstance(value, datetime):
            return value
        if isinstance(value, str):
            return datetime.fromisoformat(value.replace("Z", "+00:00"))
        raise TypeError("Invalid datetime value")


@dataclass(frozen=True)
class Config:
    cities: list[str]
    parallel: bool
    poll_interval_seconds: int
    request_timeout_seconds: int
    db_path: Path
    log_path: Path
    env: str
    log_level: str
    metrics_port: int
    slack_webhook_url: str | None
    backfill_days: int


def parse_args() -> argparse.Namespace:
    """Parse command-line arguments and merge defaults from environment settings."""
    settings = Settings()
    parser = argparse.ArgumentParser(description="Real-time weather ETL pipeline")
    parser.add_argument("--city", default=settings.city_name, help="City name to ingest")
    parser.add_argument("--cities", nargs="+", help="List of city names to ingest")
    parser.add_argument("--parallel", action="store_true", help="Ingest cities in parallel")
    parser.add_argument(
        "--interval",
        "--poll-seconds",
        type=int,
        dest="poll_seconds",
        default=settings.poll_interval_seconds,
        help="Polling interval in seconds",
    )
    parser.add_argument(
        "--timeout-seconds",
        type=int,
        default=settings.request_timeout_seconds,
        help="HTTP timeout in seconds",
    )
    parser.add_argument(
        "--db-path",
        default=str(settings.db_path),
        help="SQLite DB file path",
    )
    parser.add_argument(
        "--log-path",
        default=str(settings.log_path),
        help="Log file path",
    )
    parser.add_argument("--log-level", choices=["DEBUG", "INFO", "WARNING", "ERROR"], help="Log level")
    parser.add_argument("--env", choices=["development", "production"], default=settings.env, help="Environment")
    parser.add_argument("--metrics-port", type=int, default=settings.metrics_port, help="Port for metrics server")
    parser.add_argument("--backfill-days", type=int, default=0, help="Backfill previous N days before loop")
    parser.add_argument(
        "--once",
        "--run-once",
        action="store_true",
        dest="run_once",
        help="Run one ETL cycle and exit",
    )
    return parser.parse_args()


def build_config(args: argparse.Namespace, base_dir: Path) -> Config:
    """Build a validated runtime configuration object from CLI args and env defaults."""
    settings = Settings()
    db_path = Path(args.db_path)
    if not db_path.is_absolute():
        db_path = base_dir / db_path

    log_path = Path(args.log_path)
    if not log_path.is_absolute():
        log_path = base_dir / log_path

    if args.poll_seconds < 5:
        raise ValueError("poll-seconds must be >= 5")
    if args.timeout_seconds < 1:
        raise ValueError("timeout-seconds must be >= 1")
    if args.backfill_days < 0:
        raise ValueError("backfill-days must be >= 0")
    if args.metrics_port < 1 or args.metrics_port > 65535:
        raise ValueError("metrics-port must be between 1 and 65535")

    raw_cities = args.cities if args.cities else [args.city]
    cities = [city.strip() for city in raw_cities if city and city.strip()]
    if not cities:
        raise ValueError("At least one city is required")

    default_log_level = "WARNING" if args.env == "production" else "DEBUG"
    configured_log_level = args.log_level or settings.log_level or default_log_level

    return Config(
        cities=cities,
        parallel=args.parallel,
        poll_interval_seconds=args.poll_seconds,
        request_timeout_seconds=args.timeout_seconds,
        db_path=db_path,
        log_path=log_path,
        env=args.env,
        log_level=configured_log_level,
        metrics_port=args.metrics_port,
        slack_webhook_url=settings.slack_webhook_url,
        backfill_days=args.backfill_days,
    )


def setup_logger(log_path: Path, level: str) -> logging.Logger:
    """Configure structured JSON logging to both file and stdout."""
    logger = logging.getLogger("real_time_pipeline")
    logger.setLevel(getattr(logging, level.upper(), logging.INFO))

    if logger.handlers:
        return logger

    formatter = json_log_formatter.JsonFormatter(
        fmt="%(asctime)s %(levelname)s %(name)s %(message)s",
        rename_fields={"levelname": "severity"},
    )

    file_handler = logging.FileHandler(log_path, encoding="utf-8")
    file_handler.setFormatter(formatter)

    stream_handler = logging.StreamHandler()
    stream_handler.setFormatter(formatter)

    logger.addHandler(file_handler)
    logger.addHandler(stream_handler)
    logger.propagate = False
    return logger


def build_http_session() -> requests.Session:
    return requests.Session()


def request_with_retry(
    session: requests.Session,
    url: str,
    params: dict[str, Any],
    timeout_seconds: int,
    max_retries: int = 3,
    delay_seconds: float = 1.0,
    backoff_factor: float = 2.0,
) -> requests.Response:
    """Execute a GET request with exponential-backoff retries for transient failures."""
    delay = delay_seconds
    for attempt in range(1, max_retries + 1):
        try:
            response = session.get(url, params=params, timeout=timeout_seconds)
            response.raise_for_status()
            return response
        except requests.RequestException:
            if attempt == max_retries:
                raise
            time.sleep(delay)
            delay *= backoff_factor


def connect_db(db_path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(db_path))
    conn.execute("PRAGMA journal_mode = WAL;")
    conn.execute("PRAGMA foreign_keys = ON;")
    return conn


def init_db(connection: sqlite3.Connection) -> None:
    """Create pipeline tables and indexes if they do not exist."""
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS weather_data (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            city TEXT NOT NULL,
            latitude REAL NOT NULL,
            longitude REAL NOT NULL,
            observation_time TEXT NOT NULL,
            temperature_c REAL,
            humidity_pct REAL,
            wind_speed_kmh REAL,
            precipitation_mm REAL,
            cloud_cover_pct REAL,
            ingested_at_utc TEXT NOT NULL,
            source TEXT NOT NULL,
            UNIQUE(city, observation_time)
        )
        """
    )
    connection.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_weather_city_obstime
        ON weather_data (city, observation_time)
        """
    )
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS dead_letter_queue (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            city TEXT,
            raw_payload TEXT,
            error_message TEXT NOT NULL,
            failed_at_utc TEXT NOT NULL
        )
        """
    )
    connection.commit()


def get_coordinates(
    city_name: str,
    session: requests.Session | None = None,
    timeout_seconds: int = 30,
) -> tuple[float, float]:
    cached = _coord_cache.get(city_name)
    if cached is not None:
        return cached

    local_session = session or build_http_session()

    response = request_with_retry(
        session=local_session,
        url=GEOCODING_URL,
        params={"name": city_name, "count": 1, "language": "en", "format": "json"},
        timeout_seconds=timeout_seconds,
    )

    data = response.json()
    results = data.get("results", [])
    if not results:
        raise ValueError(f"No coordinates found for city={city_name!r}")

    first = results[0]
    latitude = first.get("latitude")
    longitude = first.get("longitude")
    if latitude is None or longitude is None:
        raise ValueError(f"Geocoding response missing coordinates for city={city_name!r}")

    coordinates = float(latitude), float(longitude)
    _coord_cache[city_name] = coordinates
    return coordinates


def fetch_weather_data(
    latitude: float,
    longitude: float,
    session: requests.Session | None = None,
    timeout_seconds: int = 30,
) -> dict[str, Any]:
    local_session = session or build_http_session()
    response = request_with_retry(
        session=local_session,
        url=FORECAST_URL,
        params={
            "latitude": latitude,
            "longitude": longitude,
            "current": "temperature_2m,relative_humidity_2m,wind_speed_10m,precipitation,cloud_cover",
        },
        timeout_seconds=timeout_seconds,
    )
    return response.json()


def fetch_historical_weather(
    latitude: float,
    longitude: float,
    observation_date: date,
    session: requests.Session | None = None,
    timeout_seconds: int = 30,
) -> dict[str, Any]:
    local_session = session or build_http_session()
    date_str = observation_date.isoformat()
    response = request_with_retry(
        session=local_session,
        url=ARCHIVE_URL,
        params={
            "latitude": latitude,
            "longitude": longitude,
            "hourly": "temperature_2m,relative_humidity_2m,wind_speed_10m,precipitation,cloud_cover",
            "start_date": date_str,
            "end_date": date_str,
            "timezone": "UTC",
        },
        timeout_seconds=timeout_seconds,
    )
    return response.json()


def validate_api_payload(payload: dict[str, Any], logger: logging.Logger | None = None) -> bool:
    local_logger = logger or logging.getLogger("real_time_pipeline")
    current = payload.get("current")
    if not isinstance(current, dict):
        local_logger.error("Payload validation failed: current field is missing or invalid")
        return False

    if not current.get("time"):
        local_logger.error("Payload validation failed: current.time is missing")
        return False

    return True


def build_clean_record(city: str, latitude: float, longitude: float, payload: dict[str, Any]) -> dict[str, Any]:
    current = payload["current"]

    return {
        "city": city,
        "latitude": latitude,
        "longitude": longitude,
        "observation_time": current.get("time"),
        "temperature_c": current.get("temperature_2m"),
        "humidity_pct": current.get("relative_humidity_2m"),
        "wind_speed_kmh": current.get("wind_speed_10m"),
        "precipitation_mm": current.get("precipitation"),
        "cloud_cover_pct": current.get("cloud_cover"),
        "ingested_at_utc": datetime.now(timezone.utc).isoformat(),
        "source": SOURCE_NAME,
    }


def build_historical_record(
    city: str,
    latitude: float,
    longitude: float,
    payload: dict[str, Any],
) -> dict[str, Any]:
    hourly = payload.get("hourly", {})
    times = hourly.get("time", [])
    if not times:
        raise ValueError("Historical payload missing hourly time values")

    def _value_at(field: str, idx: int) -> Any:
        values = hourly.get(field, [])
        if not values or idx >= len(values):
            return None
        return values[idx]

    index = len(times) - 1
    return {
        "city": city,
        "latitude": latitude,
        "longitude": longitude,
        "observation_time": times[index],
        "temperature_c": _value_at("temperature_2m", index),
        "humidity_pct": _value_at("relative_humidity_2m", index),
        "wind_speed_kmh": _value_at("wind_speed_10m", index),
        "precipitation_mm": _value_at("precipitation", index),
        "cloud_cover_pct": _value_at("cloud_cover", index),
        "ingested_at_utc": datetime.now(timezone.utc).isoformat(),
        "source": SOURCE_NAME,
    }


def validate_record_schema(record: dict[str, Any], logger: logging.Logger | None = None) -> bool:
    local_logger = logger or logging.getLogger("real_time_pipeline")
    try:
        WeatherRecord(**record)
    except ValidationError as exc:
        local_logger.error("Schema validation failed: %s", exc)
        return False
    return True


def run_quality_checks(record: dict[str, Any], logger: logging.Logger) -> None:
    null_fields = [key for key, value in record.items() if value is None]
    if null_fields:
        logger.info("Data quality: %s null field(s) detected", len(null_fields))


def is_duplicate(connection: sqlite3.Connection, city: str, observation_time: str) -> bool:
    cursor = connection.execute(
        """
        SELECT 1
        FROM weather_data
        WHERE city = ? AND observation_time = ?
        LIMIT 1
        """,
        (city, observation_time),
    )
    return cursor.fetchone() is not None


def upsert_record(connection: sqlite3.Connection, record: WeatherRecord) -> None:
    values = (
        record.city,
        record.latitude,
        record.longitude,
        record.observation_time.isoformat(),
        record.temperature_c,
        record.humidity_pct,
        record.wind_speed_kmh,
        record.precipitation_mm,
        record.cloud_cover_pct,
        record.ingested_at_utc.isoformat(),
        record.source,
    )
    connection.execute(
        """
        INSERT INTO weather_data (
            city,
            latitude,
            longitude,
            observation_time,
            temperature_c,
            humidity_pct,
            wind_speed_kmh,
            precipitation_mm,
            cloud_cover_pct,
            ingested_at_utc,
            source
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(city, observation_time) DO UPDATE SET
            temperature_c = excluded.temperature_c,
            humidity_pct = excluded.humidity_pct,
            wind_speed_kmh = excluded.wind_speed_kmh,
            precipitation_mm = excluded.precipitation_mm,
            cloud_cover_pct = excluded.cloud_cover_pct,
            ingested_at_utc = excluded.ingested_at_utc,
            source = excluded.source
        """,
        values,
    )
    connection.commit()


def insert_record(connection: sqlite3.Connection, record: dict[str, Any]) -> bool:
    model = WeatherRecord(**record)
    upsert_record(connection, model)
    return True


def save_dead_letter(
    connection: sqlite3.Connection,
    city: str,
    raw_payload: dict[str, Any] | None,
    error_message: str,
) -> None:
    connection.execute(
        """
        INSERT INTO dead_letter_queue (city, raw_payload, error_message, failed_at_utc)
        VALUES (?, ?, ?, ?)
        """,
        (
            city,
            json.dumps(raw_payload or {}),
            error_message,
            datetime.now(timezone.utc).isoformat(),
        ),
    )
    connection.commit()


def send_slack_alert(webhook_url: str | None, message: str) -> None:
    if not webhook_url:
        return
    try:
        requests.post(webhook_url, json={"text": message}, timeout=10)
    except requests.RequestException:
        return


def run_pipeline_once(
    city: str,
    config: Config,
    logger: logging.Logger,
    session: requests.Session,
    observation_date: date | None = None,
) -> None:
    """Run one end-to-end ETL cycle for one city and optional historical date."""
    logger.info("Starting ETL cycle", extra={"city": city, "observation_date": str(observation_date)})

    raw_payload: dict[str, Any] | None = None
    with ingestion_duration.labels(city=city).time():
        try:
            latitude, longitude = get_coordinates(city, session=session, timeout_seconds=config.request_timeout_seconds)

            if observation_date is None:
                raw_payload = fetch_weather_data(
                    latitude,
                    longitude,
                    session=session,
                    timeout_seconds=config.request_timeout_seconds,
                )
                if not validate_api_payload(raw_payload, logger):
                    raise ValueError("Invalid current weather payload")
                raw_record = build_clean_record(city, latitude, longitude, raw_payload)
            else:
                raw_payload = fetch_historical_weather(
                    latitude,
                    longitude,
                    observation_date=observation_date,
                    session=session,
                    timeout_seconds=config.request_timeout_seconds,
                )
                raw_record = build_historical_record(city, latitude, longitude, raw_payload)

            record = WeatherRecord(**raw_record)
            run_quality_checks(record.model_dump(), logger)

            with connect_db(config.db_path) as conn:
                init_db(conn)
                upsert_record(conn, record)

            ingestion_total.labels(city=city, status="success").inc()
            last_success.labels(city=city).set(time.time())
            logger.info(
                "Upserted weather record",
                extra={"city": record.city, "observation_time": record.observation_time.isoformat()},
            )
        except Exception as exc:
            ingestion_total.labels(city=city, status="failure").inc()
            with connect_db(config.db_path) as conn:
                init_db(conn)
                save_dead_letter(conn, city, raw_payload, str(exc))

            send_slack_alert(config.slack_webhook_url, f"Pipeline failed for {city}: {exc}")
            logger.exception("ETL cycle failed", extra={"city": city})
            raise


def run_pipeline_for_city(city: str, config: Config, logger: logging.Logger) -> None:
    session = build_http_session()
    run_pipeline_once(city, config, logger, session)


def run_backfill(config: Config, logger: logging.Logger) -> None:
    """Ingest historical observations for configured cities before live polling."""
    if config.backfill_days == 0:
        return

    logger.info("Starting backfill", extra={"days": config.backfill_days})
    for city in config.cities:
        session = build_http_session()
        for offset in range(config.backfill_days, 0, -1):
            target_date = date.today() - timedelta(days=offset)
            run_pipeline_once(city, config, logger, session, observation_date=target_date)


def run_cycle(config: Config, logger: logging.Logger) -> None:
    if config.parallel:
        max_workers = min(8, len(config.cities))
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            futures = [executor.submit(run_pipeline_for_city, city, config, logger) for city in config.cities]
            for future in as_completed(futures):
                future.result()
        return

    for city in config.cities:
        run_pipeline_for_city(city, config, logger)


def run_loop(config: Config, logger: logging.Logger, run_once: bool) -> None:
    """Run the polling loop until interrupted, or once when run_once is enabled."""
    stop_flag = {"stop": False}

    def _handle_signal(signum: int, _frame: Any) -> None:
        logger.info("Received signal=%s. Stopping pipeline.", signum)
        stop_flag["stop"] = True

    signal.signal(signal.SIGINT, _handle_signal)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle_signal)

    backfill_done = False
    while not stop_flag["stop"]:
        cycle_start = time.monotonic()
        try:
            if not backfill_done and config.backfill_days > 0:
                run_backfill(config, logger)
                backfill_done = True
            run_cycle(config, logger)
        except requests.RequestException:
            logger.exception("HTTP or network error during ETL cycle")
        except sqlite3.DatabaseError:
            logger.exception("SQLite error during ETL cycle")
        except Exception:
            logger.exception("Unexpected ETL error")

        if run_once:
            break

        elapsed = time.monotonic() - cycle_start
        sleep_seconds = max(0.0, config.poll_interval_seconds - elapsed)
        logger.info("Cycle complete in %.2fs; sleeping %.2fs", elapsed, sleep_seconds)
        time.sleep(sleep_seconds)


def main() -> int:
    """CLI entrypoint for the ETL pipeline process."""
    base_dir = Path(__file__).resolve().parent
    try:
        args = parse_args()
        config = build_config(args, base_dir)
    except ValueError as exc:
        print(f"Configuration error: {exc}", file=sys.stderr)
        return 2

    logger = setup_logger(config.log_path, config.log_level)
    start_metrics_server(config.metrics_port)
    logger.info(
        "Pipeline started",
        extra={
            "cities": ",".join(config.cities),
            "poll_seconds": config.poll_interval_seconds,
            "parallel": config.parallel,
            "db_path": str(config.db_path),
            "env": config.env,
            "metrics_port": config.metrics_port,
            "backfill_days": config.backfill_days,
        },
    )

    run_loop(config, logger, args.run_once)
    logger.info("Pipeline exited")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
