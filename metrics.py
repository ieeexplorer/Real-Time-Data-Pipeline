"""Prometheus metric definitions for ingestion monitoring."""

from __future__ import annotations

from prometheus_client import Counter, Gauge, Histogram, start_http_server

ingestion_total = Counter(
    "weather_ingestion_total",
    "Total ingestion attempts",
    ["city", "status"],
)
ingestion_duration = Histogram(
    "weather_ingestion_duration_seconds",
    "Ingestion latency",
    ["city"],
)
last_success = Gauge(
    "weather_last_success_timestamp",
    "Unix timestamp of last successful ingestion",
    ["city"],
)

_metrics_started = False


def start_metrics_server(port: int) -> None:
    """Start the Prometheus HTTP endpoint exactly once per process."""
    global _metrics_started
    if _metrics_started:
        return
    start_http_server(port)
    _metrics_started = True
