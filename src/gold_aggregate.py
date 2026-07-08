"""Gold layer — business-ready analytics (DuckDB).

Reads every Silver partition and rebuilds four analytics-ready outputs,
each written as Parquet (for BI tools) and CSV (for quick inspection):

    data/gold/daily_weather_mobility_summary.{parquet,csv}
    data/gold/station_weather_impact.{parquet,csv}
    data/gold/fact_hourly_station_weather.{parquet,csv}
    data/gold/data_quality_summary.{parquet,csv}
    data/gold/dq_report.md                     (latest run's Markdown DQ report)

Idempotency: Gold is a *deterministic full rebuild* from Silver. Re-running
for the same date overwrites the same files — no duplicates, no drift.

Run:
    python -m src.gold_aggregate [--config PATH]
"""
from __future__ import annotations

import argparse
import glob as globlib
import shutil
import sys
from pathlib import Path
from typing import Any

import duckdb

from src.utils.config import DEFAULT_CONFIG_PATH, load_config
from src.utils.logging_setup import get_logger

logger = get_logger("gold_aggregate")

GOLD_TABLES = (
    "daily_weather_mobility_summary",
    "station_weather_impact",
    "fact_hourly_station_weather",
    "data_quality_summary",
)


def _connect() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC';")
    return con


def build_daily_summary(con: duckdb.DuckDBPyConnection, cfg: dict[str, Any]) -> None:
    """One row per day: weather profile + fleet-wide mobility KPIs + severity."""
    a = cfg["analytics"]
    con.execute(f"""
        CREATE OR REPLACE TABLE daily_weather_mobility_summary AS
        WITH hourly_weather AS (
            -- Deduplicate to hour grain first so per-station fan-out doesn't
            -- multiply precipitation totals.
            SELECT DISTINCT snapshot_date, snapshot_hour,
                            temperature_c, precipitation_mm, wind_speed_kmh
            FROM silver_all
            WHERE temperature_c IS NOT NULL OR precipitation_mm IS NOT NULL
        ),
        daily_weather AS (
            SELECT snapshot_date                        AS date,
                   round(avg(temperature_c), 1)         AS avg_temperature_c,
                   round(sum(precipitation_mm), 2)      AS total_precipitation_mm,
                   round(max(wind_speed_kmh), 1)        AS max_wind_speed_kmh
            FROM hourly_weather
            GROUP BY 1
        ),
        daily_mobility AS (
            SELECT snapshot_date                        AS date,
                   count(DISTINCT station_id)           AS active_stations,
                   round(avg(utilization_rate), 4)      AS avg_utilization_rate,
                   sum(activity_proxy)                  AS total_activity_proxy,
                   count(*)                             AS snapshot_rows
            FROM silver_all
            GROUP BY 1
        )
        SELECT
            m.date,
            w.avg_temperature_c,
            w.total_precipitation_mm,
            w.max_wind_speed_kmh,
            m.active_stations,
            m.avg_utilization_rate,
            m.total_activity_proxy,
            m.snapshot_rows,
            CASE
                WHEN coalesce(w.total_precipitation_mm, 0) >= {a["severe_day_precip_mm"]}
                     OR coalesce(w.max_wind_speed_kmh, 0) >= {a["severe_wind_kmh"]}
                    THEN 'Severe'
                WHEN w.total_precipitation_mm IS NULL THEN 'Unknown'
                WHEN w.total_precipitation_mm >= {a["rainy_day_precip_mm"]} THEN 'Rainy'
                WHEN w.total_precipitation_mm > {a["wet_hour_precip_mm"]} THEN 'Light Rain'
                ELSE 'Dry'
            END AS weather_severity
        FROM daily_mobility m
        LEFT JOIN daily_weather w USING (date)
        ORDER BY m.date;
    """)


def build_station_impact(con: duckdb.DuckDBPyConnection) -> None:
    """Per station: dry vs wet utilization/activity, drop-off %, impact rank."""
    con.execute("""
        CREATE OR REPLACE TABLE station_weather_impact AS
        WITH per_station AS (
            SELECT
                station_id,
                any_value(station_name) AS station_name,
                any_value(latitude)     AS latitude,
                any_value(longitude)    AS longitude,
                round(avg(utilization_rate)
                      FILTER (WHERE hour_weather_condition = 'dry'), 4) AS avg_utilization_dry,
                round(avg(utilization_rate)
                      FILTER (WHERE hour_weather_condition = 'wet'), 4) AS avg_utilization_wet,
                round(avg(activity_proxy)
                      FILTER (WHERE hour_weather_condition = 'dry'), 2) AS avg_activity_dry,
                round(avg(activity_proxy)
                      FILTER (WHERE hour_weather_condition = 'wet'), 2) AS avg_activity_wet,
                count(*) FILTER (WHERE hour_weather_condition = 'dry')  AS dry_observations,
                count(*) FILTER (WHERE hour_weather_condition = 'wet')  AS wet_observations
            FROM silver_all
            GROUP BY station_id
        )
        SELECT
            *,
            round(avg_utilization_wet - avg_utilization_dry, 4) AS utilization_change_wet,
            round(avg_activity_wet - avg_activity_dry, 2)       AS activity_change_wet,
            -- Estimated ridership drop-off when it rains (positive = fewer
            -- rentals/returns during wet hours).
            CASE WHEN avg_activity_dry > 0 THEN
                round(100.0 * (avg_activity_dry - avg_activity_wet)
                      / avg_activity_dry, 1)
            END                                                 AS activity_dropoff_pct,
            -- 0–100 score: how strongly rain shifts this station's occupancy.
            least(100, round(100 * abs(coalesce(
                avg_utilization_wet - avg_utilization_dry, 0)), 1)) AS impact_score,
            rank() OVER (ORDER BY abs(coalesce(
                avg_utilization_wet - avg_utilization_dry, 0)) DESC) AS impact_rank
        FROM per_station
        ORDER BY impact_rank, station_id;
    """)


def build_hourly_fact(con: duckdb.DuckDBPyConnection) -> None:
    """Hour × station fact: mobility metrics side by side with weather."""
    con.execute("""
        CREATE OR REPLACE TABLE fact_hourly_station_weather AS
        SELECT
            snapshot_hour,
            station_id,
            any_value(station_name)            AS station_name,
            any_value(latitude)                AS latitude,
            any_value(longitude)               AS longitude,
            round(avg(bikes_available), 2)     AS avg_bikes_available,
            round(avg(docks_available), 2)     AS avg_docks_available,
            max(capacity)                      AS capacity,
            round(avg(utilization_rate), 4)    AS avg_utilization_rate,
            sum(activity_proxy)                AS activity_proxy,
            any_value(temperature_c)           AS temperature_c,
            any_value(precipitation_mm)        AS precipitation_mm,
            any_value(rain_mm)                 AS rain_mm,
            any_value(wind_speed_kmh)          AS wind_speed_kmh,
            any_value(humidity_pct)            AS humidity_pct,
            any_value(weather_code)            AS weather_code,
            any_value(hour_weather_condition)  AS hour_weather_condition,
            count(*)                           AS snapshots_in_hour
        FROM silver_all
        GROUP BY snapshot_hour, station_id
        ORDER BY snapshot_hour, station_id;
    """)


def build_dq_summary(con: duckdb.DuckDBPyConnection, quality_glob: str) -> None:
    """Aggregate the per-run DQ JSON files into a queryable audit table."""
    if globlib.glob(quality_glob):
        con.execute(f"""
            CREATE OR REPLACE TABLE data_quality_summary AS
            SELECT
                run_date,
                status                     AS validation_status,
                raw_snapshot_rows          AS records_processed,
                duplicates_removed,
                rejected_rows              AS records_rejected,
                passed_rows                AS records_passed,
                weather_hours,
                join_coverage_pct,
                reject_pct,
                to_json(rejects_by_rule)   AS rejects_by_rule,
                to_json(null_counts)       AS null_counts,
                generated_at_utc
            FROM read_json_auto('{quality_glob}', union_by_name = true)
            ORDER BY run_date;
        """)
    else:  # keep the Gold contract stable even if no DQ files exist yet
        con.execute("""
            CREATE OR REPLACE TABLE data_quality_summary (
                run_date VARCHAR, validation_status VARCHAR,
                records_processed BIGINT, duplicates_removed BIGINT,
                records_rejected BIGINT, records_passed BIGINT,
                weather_hours BIGINT, join_coverage_pct DOUBLE,
                reject_pct DOUBLE, rejects_by_rule VARCHAR,
                null_counts VARCHAR, generated_at_utc VARCHAR
            );
        """)


def export(con: duckdb.DuckDBPyConnection, gold_root: Path) -> None:
    """Write each Gold table as Parquet + CSV (idempotent overwrite)."""
    gold_root.mkdir(parents=True, exist_ok=True)
    for table in GOLD_TABLES:
        pq = (gold_root / f"{table}.parquet").as_posix()
        csv = (gold_root / f"{table}.csv").as_posix()
        con.execute(f"COPY {table} TO '{pq}' (FORMAT PARQUET, COMPRESSION ZSTD);")
        con.execute(f"COPY {table} TO '{csv}' (FORMAT CSV, HEADER);")
        logger.info("Exported %s (parquet + csv)", table)


def build(cfg: dict[str, Any]) -> None:
    """Build all Gold outputs from every available Silver partition."""
    silver_glob = f"{Path(cfg['lake']['silver_root']).as_posix()}/date=*/station_weather_hourly.parquet"
    if not globlib.glob(silver_glob):
        raise FileNotFoundError(
            f"No Silver partitions found ({silver_glob}). "
            "Run `python -m src.silver_clean` first."
        )

    con = _connect()
    con.execute(f"""
        CREATE OR REPLACE VIEW silver_all AS
        SELECT * FROM read_parquet('{silver_glob}', union_by_name = true);
    """)

    build_daily_summary(con, cfg)
    build_station_impact(con)
    build_hourly_fact(con)
    build_dq_summary(
        con, f"{Path(cfg['lake']['quality_root']).as_posix()}/dq_*.json"
    )

    gold_root = Path(cfg["lake"]["gold_root"])
    export(con, gold_root)

    # Ship the newest Markdown DQ report alongside the Gold artifacts.
    reports = sorted(globlib.glob(f"{Path(cfg['lake']['quality_root']).as_posix()}/dq_*.md"))
    if reports:
        shutil.copyfile(reports[-1], gold_root / "dq_report.md")

    # Preview in the run logs (visible directly in the GitHub Actions UI).
    for table in ("daily_weather_mobility_summary", "station_weather_impact"):
        df = con.execute(f"SELECT * FROM {table} LIMIT 10").fetchdf()
        logger.info("--- %s (preview) ---\n%s", table, df.to_string(index=False))


def main(argv: list[str] | None = None) -> int:
    """CLI entry point."""
    parser = argparse.ArgumentParser(description="Gold layer: business aggregates")
    parser.add_argument("--config", default=str(DEFAULT_CONFIG_PATH))
    args = parser.parse_args(argv)

    cfg = load_config(args.config)
    logger.info("=== Gold aggregation starting ===")
    try:
        build(cfg)
    except (FileNotFoundError, duckdb.Error) as exc:
        logger.error("Gold FAILED: %s", exc)
        return 1
    logger.info("=== Gold aggregation completed successfully ===")
    return 0


if __name__ == "__main__":
    sys.exit(main())
