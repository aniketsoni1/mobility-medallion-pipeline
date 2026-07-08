"""Silver layer — cleansing, validation and conforming (DuckDB).

Reads the Bronze partition for one run date and produces a conformed,
weather-enriched station snapshot table:

    data/silver/date=YYYY-MM-DD/station_weather_hourly.parquet   (ZSTD)
    data/silver/date=YYYY-MM-DD/quarantine.parquet               (rejects + reason)
    data/silver/_quality/dq_YYYY-MM-DD.{json,md}                 (DQ report)

What happens here
-----------------
1. Flatten nested GBFS JSON (``data.stations[]``) and Open-Meteo hourly arrays
   with DuckDB-native ``read_json_auto`` + ``unnest``.
2. Enforce schema explicitly with ``TRY_CAST`` (bad values become NULL and are
   caught by quality rules instead of crashing the run).
3. Deduplicate snapshots on (station_id, last_reported_ts).
4. Apply declarative quality rules (src/quality/checks.py); bad rows are
   quarantined with a reason, never silently dropped.
5. Derive station metrics (capacity, utilization, activity proxy from
   consecutive-snapshot deltas, station status).
6. Join each snapshot to its hourly weather record (timestamps truncated to
   the hour, everything in UTC).

Idempotency: outputs are partitioned by run date and fully overwritten, so
re-running a date replaces its partition without duplicates.

Run:
    python -m src.silver_clean [--date YYYY-MM-DD] [--config PATH]
"""
from __future__ import annotations

import argparse
import glob as globlib
import os
import sys
from datetime import date
from pathlib import Path
from typing import Any

import duckdb

from src.bronze_ingest import SRC_STATION_INFO, SRC_STATION_STATUS, SRC_WEATHER
from src.quality.checks import (
    count_by_rule,
    null_counts,
    reject_reason_case,
    snapshot_rules,
)
from src.quality.report import write_report
from src.utils.config import DEFAULT_CONFIG_PATH, load_config
from src.utils.io import partition_path, utc_now
from src.utils.logging_setup import get_logger

logger = get_logger("silver_clean")

# Columns whose null counts we track for observability.
KEY_COLUMNS = [
    "station_id", "bikes_available", "docks_available",
    "latitude", "longitude", "capacity", "temperature_c", "precipitation_mm",
]


def _glob_exists(pattern: str) -> bool:
    return len(globlib.glob(pattern, recursive=True)) > 0


def _connect() -> duckdb.DuckDBPyConnection:
    """In-memory DuckDB with a UTC session so epoch→timestamp casts are naive UTC."""
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC';")
    return con


# --------------------------------------------------------------------------- #
# Staging (flatten + explicit schema)
# --------------------------------------------------------------------------- #
def stage_station_status(con: duckdb.DuckDBPyConnection, status_glob: str) -> None:
    """Flatten GBFS station_status files into one row per station snapshot."""
    con.execute(f"""
        CREATE OR REPLACE TABLE stg_status_raw AS
        SELECT
            u.station_id::VARCHAR                                        AS station_id,
            TRY_CAST(u.num_bikes_available AS INTEGER)                   AS bikes_available,
            TRY_CAST(u.num_docks_available AS INTEGER)                   AS docks_available,
            TRY_CAST(u.is_renting AS INTEGER)                            AS is_renting,
            TRY_CAST(u.is_returning AS INTEGER)                          AS is_returning,
            to_timestamp(TRY_CAST(u.last_reported AS BIGINT))::TIMESTAMP AS last_reported_ts,
            filename                                                     AS source_file
        FROM (
            SELECT unnest(data.stations) AS u, filename
            FROM read_json_auto('{status_glob}',
                                filename = true,
                                union_by_name = true,
                                maximum_object_size = 134217728)
        );
    """)

    # Deduplicate: the same (station, report time) can appear in overlapping
    # snapshots; keep the row from the most recent file.
    con.execute("""
        CREATE OR REPLACE TABLE stg_status AS
        SELECT * FROM stg_status_raw
        QUALIFY row_number() OVER (
            PARTITION BY station_id, last_reported_ts
            ORDER BY source_file DESC
        ) = 1;
    """)


def stage_station_dim(con: duckdb.DuckDBPyConnection, info_glob: str) -> None:
    """Latest known attributes per station (name, coordinates, capacity)."""
    con.execute(f"""
        CREATE OR REPLACE TABLE stg_station_dim AS
        SELECT
            u.station_id::VARCHAR           AS station_id,
            u.name::VARCHAR                 AS station_name,
            TRY_CAST(u.lat AS DOUBLE)       AS latitude,
            TRY_CAST(u.lon AS DOUBLE)       AS longitude,
            TRY_CAST(u.capacity AS INTEGER) AS capacity,
            filename                        AS source_file
        FROM (
            SELECT unnest(data.stations) AS u, filename
            FROM read_json_auto('{info_glob}',
                                filename = true,
                                union_by_name = true,
                                maximum_object_size = 134217728)
        )
        QUALIFY row_number() OVER (
            PARTITION BY station_id ORDER BY source_file DESC
        ) = 1;
    """)


def stage_weather(con: duckdb.DuckDBPyConnection, weather_glob: str) -> None:
    """Unnest Open-Meteo parallel hourly arrays into one row per hour."""
    con.execute(f"""
        CREATE OR REPLACE TABLE stg_weather AS
        WITH raw AS (
            SELECT
                unnest(hourly.time)                 AS time_str,
                unnest(hourly.temperature_2m)       AS temperature_2m,
                unnest(hourly.precipitation)        AS precipitation,
                unnest(hourly.rain)                 AS rain,
                unnest(hourly.wind_speed_10m)       AS wind_speed_10m,
                unnest(hourly.relative_humidity_2m) AS relative_humidity_2m,
                unnest(hourly.weather_code)         AS weather_code,
                filename
            FROM read_json_auto('{weather_glob}',
                                filename = true, union_by_name = true)
        )
        SELECT
            strptime(time_str::VARCHAR, '%Y-%m-%dT%H:%M') AS weather_hour,
            TRY_CAST(temperature_2m AS DOUBLE)            AS temperature_c,
            TRY_CAST(precipitation AS DOUBLE)             AS precipitation_mm,
            TRY_CAST(rain AS DOUBLE)                      AS rain_mm,
            TRY_CAST(wind_speed_10m AS DOUBLE)            AS wind_speed_kmh,
            TRY_CAST(relative_humidity_2m AS DOUBLE)      AS humidity_pct,
            TRY_CAST(weather_code AS INTEGER)             AS weather_code
        FROM raw
        WHERE time_str IS NOT NULL
        -- Overlapping pulls repeat hours; keep the freshest observation.
        QUALIFY row_number() OVER (PARTITION BY time_str ORDER BY filename DESC) = 1;
    """)


# --------------------------------------------------------------------------- #
# Validation + conform
# --------------------------------------------------------------------------- #
def validate_and_conform(
    con: duckdb.DuckDBPyConnection, cfg: dict[str, Any]
) -> None:
    """Tag rows with quality-rule violations, then build the Silver table."""
    rules = snapshot_rules(cfg["quality"]["max_future_timestamp_minutes"])
    reject_case = reject_reason_case(rules)
    wet_mm = cfg["analytics"]["wet_hour_precip_mm"]

    # Enrich snapshots with the station dimension, then evaluate rules once.
    con.execute(f"""
        CREATE OR REPLACE TABLE stg_validated AS
        SELECT s.*, d.station_name, d.latitude, d.longitude, d.capacity,
               {reject_case} AS reject_reason
        FROM stg_status s
        LEFT JOIN stg_station_dim d USING (station_id);
    """)

    con.execute(f"""
        CREATE OR REPLACE TABLE silver AS
        WITH clean AS (
            SELECT * FROM stg_validated WHERE reject_reason IS NULL
        ),
        derived AS (
            SELECT
                station_id,
                station_name,
                latitude,
                longitude,
                bikes_available,
                docks_available,
                -- GBFS capacity is sometimes 0/NULL; fall back to bikes+docks.
                COALESCE(NULLIF(capacity, 0),
                         bikes_available + docks_available)         AS capacity,
                is_renting,
                is_returning,
                last_reported_ts                                    AS snapshot_ts,
                date_trunc('hour', last_reported_ts)                AS snapshot_hour,
                CAST(last_reported_ts AS DATE)                      AS snapshot_date,
                round(bikes_available / NULLIF(
                    COALESCE(NULLIF(capacity, 0),
                             bikes_available + docks_available), 0), 4)
                                                                    AS utilization_rate,
                bikes_available - lag(bikes_available) OVER w       AS bikes_delta,
                -- Activity proxy: |change in bikes| between consecutive
                -- snapshots ≈ rentals + returns at the station.
                abs(bikes_available - lag(bikes_available) OVER w)  AS activity_proxy,
                CASE
                    WHEN is_renting = 1 AND is_returning = 1 THEN 'active'
                    WHEN COALESCE(is_renting, 0) = 0
                         AND COALESCE(is_returning, 0) = 0 THEN 'offline'
                    ELSE 'partial'
                END                                                 AS station_status
            FROM clean
            WINDOW w AS (PARTITION BY station_id ORDER BY last_reported_ts)
        )
        SELECT
            d.*,
            w.temperature_c,
            w.precipitation_mm,
            w.rain_mm,
            w.wind_speed_kmh,
            w.humidity_pct,
            w.weather_code,
            CASE
                WHEN w.precipitation_mm IS NULL THEN NULL
                WHEN w.precipitation_mm > {wet_mm} THEN 'wet'
                ELSE 'dry'
            END AS hour_weather_condition
        FROM derived d
        LEFT JOIN stg_weather w ON d.snapshot_hour = w.weather_hour;
    """)


# --------------------------------------------------------------------------- #
# Metrics + persistence
# --------------------------------------------------------------------------- #
def collect_dq_metrics(
    con: duckdb.DuckDBPyConnection, cfg: dict[str, Any], run_day: date
) -> dict[str, Any]:
    """Assemble the run's data quality summary (persisted for Gold + humans)."""
    rules = snapshot_rules(cfg["quality"]["max_future_timestamp_minutes"])

    def scalar(sql: str) -> int:
        return int(con.execute(sql).fetchone()[0])

    raw = scalar("SELECT count(*) FROM stg_status_raw")
    dedup = scalar("SELECT count(*) FROM stg_status")
    rejected = scalar("SELECT count(*) FROM stg_validated WHERE reject_reason IS NOT NULL")
    passed = scalar("SELECT count(*) FROM silver")
    weather_hours = scalar("SELECT count(*) FROM stg_weather")
    weather_missing = scalar(
        "SELECT count(*) FROM stg_weather "
        "WHERE temperature_c IS NULL OR precipitation_mm IS NULL"
    )
    joined = scalar("SELECT count(*) FROM silver WHERE temperature_c IS NOT NULL")
    coverage = round(100.0 * joined / passed, 1) if passed else 0.0

    warnings: list[str] = []
    if coverage < cfg["quality"]["min_join_coverage_pct"]:
        warnings.append(
            f"Weather join coverage {coverage}% is below the "
            f"{cfg['quality']['min_join_coverage_pct']}% threshold."
        )
    reject_pct = round(100.0 * rejected / dedup, 1) if dedup else 0.0
    if reject_pct > cfg["quality"]["max_reject_pct"]:
        warnings.append(f"Reject rate {reject_pct}% exceeds threshold.")
    if weather_missing:
        warnings.append(
            f"{weather_missing} weather hour(s) missing temperature or precipitation."
        )

    status = "FAIL" if passed == 0 else ("WARN" if warnings else "PASS")
    return {
        "run_date": run_day.isoformat(),
        "generated_at_utc": utc_now().isoformat(),
        "raw_snapshot_rows": raw,
        "duplicates_removed": raw - dedup,
        "rejected_rows": rejected,
        "passed_rows": passed,
        "weather_hours": weather_hours,
        "weather_hours_missing_metrics": weather_missing,
        "join_coverage_pct": coverage,
        "reject_pct": reject_pct,
        "rejects_by_rule": count_by_rule(
            con, "(SELECT * FROM stg_validated WHERE reject_reason IS NOT NULL)", rules
        ),
        "null_counts": null_counts(con, "silver", KEY_COLUMNS),
        "warnings": warnings,
        "status": status,
    }


def write_outputs(
    con: duckdb.DuckDBPyConnection, cfg: dict[str, Any], run_day: date
) -> Path:
    """Write the Silver partition (full overwrite → idempotent re-runs)."""
    out_dir = Path(cfg["lake"]["silver_root"]) / f"date={run_day.isoformat()}"
    out_dir.mkdir(parents=True, exist_ok=True)

    silver_path = out_dir / "station_weather_hourly.parquet"
    con.execute(f"""
        COPY (SELECT * FROM silver ORDER BY station_id, snapshot_ts)
        TO '{silver_path.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD);
    """)
    con.execute(f"""
        COPY (SELECT * FROM stg_validated WHERE reject_reason IS NOT NULL)
        TO '{(out_dir / "quarantine.parquet").as_posix()}'
        (FORMAT PARQUET, COMPRESSION ZSTD);
    """)
    return silver_path


def process(run_day: date, cfg: dict[str, Any]) -> dict[str, Any]:
    """Run the full Silver transformation for one date; returns DQ metrics."""
    bronze = cfg["lake"]["bronze_root"]
    status_glob = (partition_path(bronze, SRC_STATION_STATUS, run_day) / "*.json").as_posix()
    weather_glob = (partition_path(bronze, SRC_WEATHER, run_day) / "*.json").as_posix()
    # The station dimension changes rarely — use every file ever landed and
    # keep the latest record per station.
    info_glob = f"{Path(bronze).as_posix()}/{SRC_STATION_INFO}/**/*.json"

    if not _glob_exists(status_glob):
        raise FileNotFoundError(
            f"No Bronze station_status files for {run_day} (looked in {status_glob}). "
            "Run `python -m src.bronze_ingest` first."
        )
    if not _glob_exists(info_glob):
        raise FileNotFoundError(f"No Bronze station_information files ({info_glob}).")
    if not _glob_exists(weather_glob):
        # Weather missing is survivable: the LEFT JOIN yields NULL weather and
        # the DQ report flags low join coverage.
        logger.warning("No weather files for %s — Silver will have no weather match.", run_day)
        weather_glob_effective = f"{Path(bronze).as_posix()}/{SRC_WEATHER}/**/*.json"
        if not _glob_exists(weather_glob_effective):
            weather_glob_effective = ""
    else:
        weather_glob_effective = weather_glob

    con = _connect()
    logger.info("Staging Bronze inputs for %s ...", run_day)
    stage_station_status(con, status_glob)
    stage_station_dim(con, info_glob)
    if weather_glob_effective:
        stage_weather(con, weather_glob_effective)
    else:  # no weather anywhere: empty table so downstream SQL still runs
        con.execute("""
            CREATE OR REPLACE TABLE stg_weather (
                weather_hour TIMESTAMP, temperature_c DOUBLE,
                precipitation_mm DOUBLE, rain_mm DOUBLE, wind_speed_kmh DOUBLE,
                humidity_pct DOUBLE, weather_code INTEGER
            );
        """)

    logger.info("Validating and conforming ...")
    validate_and_conform(con, cfg)

    dq = collect_dq_metrics(con, cfg, run_day)
    silver_path = write_outputs(con, cfg, run_day)

    quality_root = Path(cfg["lake"]["quality_root"])
    write_report(
        dq,
        quality_root / f"dq_{run_day.isoformat()}.md",
        quality_root / f"dq_{run_day.isoformat()}.json",
    )

    logger.info(
        "Silver complete: %d passed, %d rejected, %d duplicates removed -> %s [%s]",
        dq["passed_rows"], dq["rejected_rows"], dq["duplicates_removed"],
        silver_path, dq["status"],
    )
    return dq


def resolve_run_date(date_arg: str | None) -> date:
    """--date arg > PIPELINE_DATE env > today (UTC)."""
    raw = date_arg or os.getenv("PIPELINE_DATE")
    return date.fromisoformat(raw) if raw else utc_now().date()


def main(argv: list[str] | None = None) -> int:
    """CLI entry point."""
    parser = argparse.ArgumentParser(description="Silver layer: clean + conform")
    parser.add_argument("--config", default=str(DEFAULT_CONFIG_PATH))
    parser.add_argument("--date", help="Partition date YYYY-MM-DD (default: today UTC)")
    args = parser.parse_args(argv)

    cfg = load_config(args.config)
    run_day = resolve_run_date(args.date)
    logger.info("=== Silver transformation starting (date %s) ===", run_day)
    try:
        dq = process(run_day, cfg)
    except (FileNotFoundError, duckdb.Error) as exc:
        logger.error("Silver FAILED: %s", exc)
        return 1
    if dq["status"] == "FAIL":
        logger.error("Silver produced zero valid rows — failing the run.")
        return 1
    logger.info("=== Silver transformation completed [%s] ===", dq["status"])
    return 0


if __name__ == "__main__":
    sys.exit(main())
