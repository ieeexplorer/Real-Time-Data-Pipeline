"""Generate a simple data quality summary over the latest pipeline records."""

from __future__ import annotations

import argparse
import json
import sqlite3
from pathlib import Path

import pandas as pd


def build_report(db_path: Path) -> dict:
    """Return null, duplicate, and outlier metrics for the previous 24 hours."""
    with sqlite3.connect(str(db_path)) as conn:
        table_exists = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='weather_data'"
        ).fetchone()
        if table_exists is None:
            return {
                "total_records": 0,
                "null_percentage": {},
                "duplicates_by_city_time": 0,
                "temperature_outliers": 0,
            }

        df = pd.read_sql_query(
            """
            SELECT *
            FROM weather_data
            WHERE ingested_at_utc >= datetime('now', '-1 day')
            """,
            conn,
        )

    if df.empty:
        return {
            "total_records": 0,
            "null_percentage": {},
            "duplicates_by_city_time": 0,
            "temperature_outliers": 0,
        }

    report = {
        "total_records": int(len(df)),
        "null_percentage": {k: float(v) for k, v in df.isnull().mean().to_dict().items()},
        "duplicates_by_city_time": int(df.duplicated(subset=["city", "observation_time"]).sum()),
        "temperature_outliers": int(
            len(df[(df["temperature_c"] < -50) | (df["temperature_c"] > 60)])
        ),
    }
    return report


def main() -> int:
    """CLI entrypoint for quality report generation."""
    parser = argparse.ArgumentParser(description="Generate daily quality report")
    parser.add_argument("--db-path", default="weather_pipeline.db", help="SQLite DB path")
    args = parser.parse_args()

    report = build_report(Path(args.db_path))
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
