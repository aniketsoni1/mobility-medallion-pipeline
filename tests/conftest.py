"""Shared fixtures: a temporary data lake pre-loaded with sample Bronze data.

The sample payloads in ``sample_data/payloads`` carry fixed timestamps on
2026-07-05 and deliberately corrupted rows (negative counts, missing station
IDs, bad coordinates, future timestamps, duplicates) so the quality gates are
exercised deterministically.
"""
from __future__ import annotations

import shutil
from datetime import date
from pathlib import Path

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
PAYLOADS = REPO_ROOT / "sample_data" / "payloads"

# The date embedded in the sample payloads.
FIXTURE_DATE = date(2026, 7, 5)


@pytest.fixture()
def lake_cfg(tmp_path: Path) -> dict:
    """Real config re-pointed at a temp lake seeded with sample Bronze files."""
    cfg = yaml.safe_load((REPO_ROOT / "config" / "config.yaml").read_text())
    lake = tmp_path / "data"
    cfg["lake"] = {
        "bronze_root": str(lake / "bronze"),
        "silver_root": str(lake / "silver"),
        "gold_root": str(lake / "gold"),
        "quality_root": str(lake / "silver" / "_quality"),
    }

    part = "year=2026/month=07/day=05"
    mapping = {
        "station_information.json":
            f"citibike_station_information/{part}/citibike_station_information_20260705T120000Z.json",
        "station_status_t0.json":
            f"citibike_station_status/{part}/citibike_station_status_20260705T120000Z.json",
        "station_status_t1.json":
            f"citibike_station_status/{part}/citibike_station_status_20260705T130000Z.json",
        "weather.json":
            f"openmeteo_weather/{part}/openmeteo_weather_20260705T120000Z.json",
    }
    for src, dst in mapping.items():
        target = lake / "bronze" / dst
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(PAYLOADS / src, target)
    return cfg
