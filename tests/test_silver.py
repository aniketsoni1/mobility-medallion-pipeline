"""Integration tests for the Silver layer against deterministic sample data.

Sample Bronze data contains 16 raw snapshot rows:
- 8 valid rows (S001, S002, S008, S009 at 12:00 and 13:00 UTC)
- 1 exact duplicate (S001 @ 12:00 repeated in the 13:00 file)
- 7 rows violating quality rules (bad coords, unknown station, negative
  bikes, future timestamp, missing station_id)
"""
from __future__ import annotations

from pathlib import Path

import duckdb

from src.silver_clean import process
from tests.conftest import FIXTURE_DATE


def test_silver_end_to_end_quality_and_join(lake_cfg):
    dq = process(FIXTURE_DATE, lake_cfg)

    # Volume accounting
    assert dq["raw_snapshot_rows"] == 16
    assert dq["duplicates_removed"] == 1
    assert dq["rejected_rows"] == 7
    assert dq["passed_rows"] == 8
    assert dq["weather_hours"] == 24

    # Rule-level counts (rules are evaluated independently, so a row may
    # match several — the CASE tagging in quarantine picks the first).
    rejects = dq["rejects_by_rule"]
    assert rejects["missing_station_id"] == 1
    assert rejects["invalid_bike_count"] == 1
    assert rejects["future_timestamp"] == 1
    assert rejects["missing_or_invalid_coordinates"] >= 4  # S003 x2, S004 x2

    # Weather observability: fixture has one hour with null temperature.
    assert dq["weather_hours_missing_metrics"] == 1
    assert dq["join_coverage_pct"] == 100.0
    assert dq["status"] == "WARN"  # high reject % + missing weather metric


def test_silver_output_metrics_and_weather_enrichment(lake_cfg):
    process(FIXTURE_DATE, lake_cfg)
    silver = Path(lake_cfg["lake"]["silver_root"]) / f"date={FIXTURE_DATE}" \
        / "station_weather_hourly.parquet"
    assert silver.exists()

    con = duckdb.connect()
    df = con.execute(
        f"SELECT * FROM read_parquet('{silver.as_posix()}') "
        "WHERE station_id = 'S001' ORDER BY snapshot_ts"
    ).fetchdf()
    assert len(df) == 2

    noon, one_pm = df.iloc[0], df.iloc[1]
    assert noon["utilization_rate"] == 0.3333          # 10 bikes / 30 capacity
    assert noon["hour_weather_condition"] == "dry"     # 12:00 precip = 0.0
    assert one_pm["hour_weather_condition"] == "wet"   # 13:00 precip = 1.2
    assert one_pm["precipitation_mm"] == 1.2
    assert one_pm["activity_proxy"] == 4               # |6 - 10| bikes delta

    # Quarantine keeps every rejected row with an explicit reason.
    quarantine = silver.parent / "quarantine.parquet"
    qdf = con.execute(
        f"SELECT reject_reason, count(*) n FROM read_parquet('{quarantine.as_posix()}') "
        "GROUP BY 1"
    ).fetchdf()
    assert qdf["n"].sum() == 7
    assert qdf["reject_reason"].notna().all()


def test_silver_rerun_is_idempotent(lake_cfg):
    dq1 = process(FIXTURE_DATE, lake_cfg)
    dq2 = process(FIXTURE_DATE, lake_cfg)  # same date, second run
    assert dq1["passed_rows"] == dq2["passed_rows"]

    silver = Path(lake_cfg["lake"]["silver_root"]) / f"date={FIXTURE_DATE}" \
        / "station_weather_hourly.parquet"
    n = duckdb.connect().execute(
        f"SELECT count(*) FROM read_parquet('{silver.as_posix()}')"
    ).fetchone()[0]
    assert n == 8  # overwritten, not appended
