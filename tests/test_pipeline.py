from __future__ import annotations

import sqlite3

import requests

import main


class DummyResponse:
    def __init__(self, payload: dict):
        self._payload = payload

    def raise_for_status(self) -> None:
        return

    def json(self) -> dict:
        return self._payload


SAMPLE_GEO_RESPONSE = {
    "results": [{"latitude": 51.5, "longitude": -0.12}],
}

SAMPLE_WEATHER_RESPONSE = {
    "current": {
        "time": "2026-04-11T12:00:00Z",
        "temperature_2m": 15.2,
        "relative_humidity_2m": 78,
        "wind_speed_10m": 12.3,
        "precipitation": 0.0,
        "cloud_cover": 25,
    }
}


def test_get_coordinates_uses_response(monkeypatch):
    main._coord_cache.clear()

    def fake_request_with_retry(*_args, **_kwargs):
        return DummyResponse(SAMPLE_GEO_RESPONSE)

    monkeypatch.setattr(main, "request_with_retry", fake_request_with_retry)

    lat, lon = main.get_coordinates("London", session=requests.Session(), timeout_seconds=5)

    assert lat == 51.5
    assert lon == -0.12


def test_get_coordinates_uses_cache(monkeypatch):
    main._coord_cache.clear()
    main._coord_cache["London"] = (51.5, -0.12)

    called = {"value": False}

    def fake_request_with_retry(*_args, **_kwargs):
        called["value"] = True
        return DummyResponse(SAMPLE_GEO_RESPONSE)

    monkeypatch.setattr(main, "request_with_retry", fake_request_with_retry)

    lat, lon = main.get_coordinates("London", session=requests.Session(), timeout_seconds=5)

    assert lat == 51.5
    assert lon == -0.12
    assert called["value"] is False


def test_fetch_weather_data(monkeypatch):
    def fake_request_with_retry(*_args, **_kwargs):
        return DummyResponse(SAMPLE_WEATHER_RESPONSE)

    monkeypatch.setattr(main, "request_with_retry", fake_request_with_retry)

    data = main.fetch_weather_data(51.5, -0.12, session=requests.Session(), timeout_seconds=5)

    assert data["current"]["temperature_2m"] == 15.2


def test_validate_api_payload():
    assert main.validate_api_payload(SAMPLE_WEATHER_RESPONSE) is True
    assert main.validate_api_payload({}) is False


def test_build_clean_record():
    record = main.build_clean_record("London", 51.5, -0.12, SAMPLE_WEATHER_RESPONSE)

    assert record["city"] == "London"
    assert record["temperature_c"] == 15.2


def test_validate_record_schema():
    good_record = {
        "city": "London",
        "latitude": 51.5,
        "longitude": -0.12,
        "observation_time": "2026-04-11T12:00:00Z",
        "ingested_at_utc": "2026-04-11T12:05:00Z",
        "source": "open-meteo",
    }

    assert main.validate_record_schema(good_record) is True

    bad_record = dict(good_record)
    del bad_record["observation_time"]

    assert main.validate_record_schema(bad_record) is False


def test_is_duplicate(tmp_path):
    db_path = tmp_path / "test.db"
    conn = sqlite3.connect(db_path)
    conn.execute(
        """
        CREATE TABLE weather_data (
            city TEXT,
            observation_time TEXT,
            UNIQUE(city, observation_time)
        )
        """
    )
    conn.execute("INSERT INTO weather_data VALUES (?, ?)", ("London", "2026-04-11T12:00:00Z"))
    conn.commit()

    assert main.is_duplicate(conn, "London", "2026-04-11T12:00:00Z") is True
    assert main.is_duplicate(conn, "Paris", "2026-04-11T12:00:00Z") is False

    conn.close()
