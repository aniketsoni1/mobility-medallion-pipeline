"""Unit tests for lake I/O helpers and bronze offline re-timing."""
from __future__ import annotations

import json
from datetime import date, datetime, timezone
from pathlib import Path

from src.bronze_ingest import retime_status_payload, retime_weather_payload
from src.utils.io import atomic_write_json, partition_path, write_sidecar_metadata


def test_partition_path_is_hive_style():
    p = partition_path("data/bronze", "citibike_station_status", date(2026, 7, 5))
    assert p.as_posix() == "data/bronze/citibike_station_status/year=2026/month=07/day=05"


def test_atomic_write_json_creates_dirs_and_valid_json(tmp_path: Path):
    target = tmp_path / "a" / "b" / "payload.json"
    atomic_write_json({"x": [1, 2, 3]}, target)
    assert json.loads(target.read_text()) == {"x": [1, 2, 3]}
    assert not list(target.parent.glob("*.tmp"))  # no temp litter


def test_sidecar_metadata_next_to_data_file(tmp_path: Path):
    data_file = tmp_path / "raw.json"
    atomic_write_json({}, data_file)
    write_sidecar_metadata(data_file, {"layer": "bronze"})
    sidecar = tmp_path / "raw.json.meta.json"
    assert json.loads(sidecar.read_text())["layer"] == "bronze"


def test_retime_status_payload_shifts_all_timestamps():
    payload = {"last_updated": 1, "data": {"stations": [
        {"station_id": "A", "last_reported": 1},
        {"station_id": "B", "last_reported": 2},
    ]}}
    run_dt = datetime(2026, 7, 6, 12, 0, tzinfo=timezone.utc)
    out = retime_status_payload(payload, run_dt, offset_minutes=0)
    expected = int(run_dt.timestamp())
    assert out["last_updated"] == expected
    assert all(s["last_reported"] == expected for s in out["data"]["stations"])
    assert payload["last_updated"] == 1  # original untouched (deep copy)


def test_retime_weather_payload_rewrites_time_axis():
    payload = {"hourly": {"time": ["x"] * 24, "temperature_2m": [20.0] * 24}}
    out = retime_weather_payload(payload, date(2026, 7, 6))
    assert out["hourly"]["time"][0] == "2026-07-06T00:00"
    assert out["hourly"]["time"][23] == "2026-07-06T23:00"
    assert len(out["hourly"]["time"]) == 24
