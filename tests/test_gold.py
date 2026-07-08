"""Integration tests for the Gold layer (built on top of a real Silver run)."""
from __future__ import annotations

from pathlib import Path

import duckdb
import pytest

from src.gold_aggregate import GOLD_TABLES, build
from src.silver_clean import process
from tests.conftest import FIXTURE_DATE


@pytest.fixture()
def gold_root(lake_cfg) -> Path:
    process(FIXTURE_DATE, lake_cfg)
    build(lake_cfg)
    return Path(lake_cfg["lake"]["gold_root"])


def test_all_gold_outputs_exist(gold_root):
    for table in GOLD_TABLES:
        assert (gold_root / f"{table}.parquet").exists()
        assert (gold_root / f"{table}.csv").exists()
    assert (gold_root / "dq_report.md").exists()


def test_daily_summary_metrics(gold_root):
    df = duckdb.connect().execute(
        f"SELECT * FROM read_parquet('{(gold_root / 'daily_weather_mobility_summary.parquet').as_posix()}')"
    ).fetchdf()
    assert len(df) == 1
    row = df.iloc[0]
    assert str(row["date"])[:10] == "2026-07-05"  # pandas renders DATE as Timestamp
    assert row["active_stations"] == 4
    # Snapshot hours are 12:00 (0.0mm) + 13:00 (1.2mm) -> light rain day.
    assert row["total_precipitation_mm"] == 1.2
    assert row["weather_severity"] == "Light Rain"
    assert row["total_activity_proxy"] == 15  # S001:4 + S002:3 + S008:3 + S009:5


def test_station_impact_dry_vs_wet(gold_root):
    df = duckdb.connect().execute(
        f"SELECT * FROM read_parquet('{(gold_root / 'station_weather_impact.parquet').as_posix()}') "
        "WHERE station_id = 'S001'"
    ).fetchdf()
    row = df.iloc[0]
    assert row["avg_utilization_dry"] == 0.3333    # 10/30 at 12:00
    assert row["avg_utilization_wet"] == 0.2       # 6/30 at 13:00
    assert row["utilization_change_wet"] == -0.1333
    assert 0 <= row["impact_score"] <= 100
    assert row["impact_rank"] >= 1


def test_hourly_fact_grain(gold_root):
    df = duckdb.connect().execute(
        f"SELECT * FROM read_parquet('{(gold_root / 'fact_hourly_station_weather.parquet').as_posix()}')"
    ).fetchdf()
    # 4 valid stations x 2 hours = 8 hour-station rows.
    assert len(df) == 8
    assert df.duplicated(subset=["snapshot_hour", "station_id"]).sum() == 0


def test_dq_summary_reflects_silver_run(gold_root):
    df = duckdb.connect().execute(
        f"SELECT * FROM read_parquet('{(gold_root / 'data_quality_summary.parquet').as_posix()}')"
    ).fetchdf()
    assert len(df) == 1
    row = df.iloc[0]
    assert row["records_processed"] == 16
    assert row["records_rejected"] == 7
    assert row["records_passed"] == 8
    assert row["validation_status"] in {"PASS", "WARN"}


def test_gold_rerun_is_idempotent(gold_root, lake_cfg):
    build(lake_cfg)  # second run over the same Silver data
    df = duckdb.connect().execute(
        f"SELECT * FROM read_parquet('{(gold_root / 'daily_weather_mobility_summary.parquet').as_posix()}')"
    ).fetchdf()
    assert len(df) == 1  # still one row per day — no duplicates
