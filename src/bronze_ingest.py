"""Bronze layer — raw ingestion.

Pulls raw JSON from two free, keyless public APIs and lands it *unmodified*
in a hive-partitioned local data lake:

    data/bronze/<source>/year=YYYY/month=MM/day=DD/<source>_<UTC ts>.json

Sources
-------
- CitiBike GBFS ``station_information`` (dimension: names, coords, capacity)
- CitiBike GBFS ``station_status``      (fact: bikes/docks available right now)
- Open-Meteo hourly forecast+history    (temperature, precipitation, wind, ...)

Design notes
------------
- Raw payloads are stored byte-for-byte as received; ingestion metadata goes
  into a ``.meta.json`` sidecar (lineage without contaminating the source).
- Each source is fetched independently with retry/backoff; one failing source
  does not prevent the others from landing, but the process exits non-zero so
  the orchestrator can alert.
- ``--offline`` ingests bundled sample payloads (re-timed to the run date) so
  the pipeline is demoable and testable with zero network access.

Run:
    python -m src.bronze_ingest [--offline] [--date YYYY-MM-DD] [--config PATH]
"""
from __future__ import annotations

import argparse
import copy
import json
import os
import sys
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

from src.utils.config import DEFAULT_CONFIG_PATH, load_config
from src.utils.http import FetchError, fetch_json
from src.utils.io import atomic_write_json, partition_path, utc_now, write_sidecar_metadata
from src.utils.logging_setup import get_logger

logger = get_logger("bronze_ingest")

SAMPLE_DIR = Path("sample_data/payloads")

# Bronze source folder names (referenced again by the Silver layer).
SRC_STATION_INFO = "citibike_station_information"
SRC_STATION_STATUS = "citibike_station_status"
SRC_WEATHER = "openmeteo_weather"


# --------------------------------------------------------------------------- #
# Live fetchers
# --------------------------------------------------------------------------- #
def fetch_station_information(cfg: dict[str, Any]) -> dict[str, Any]:
    """Fetch the GBFS station dimension feed."""
    http = cfg["http"]
    return fetch_json(
        cfg["sources"]["mobility"]["station_information_url"],
        timeout=http["timeout_seconds"],
        max_retries=http["max_retries"],
        backoff_base=http["backoff_base_seconds"],
        logger=logger,
    )


def fetch_station_status(cfg: dict[str, Any]) -> dict[str, Any]:
    """Fetch the GBFS live station availability feed."""
    http = cfg["http"]
    return fetch_json(
        cfg["sources"]["mobility"]["station_status_url"],
        timeout=http["timeout_seconds"],
        max_retries=http["max_retries"],
        backoff_base=http["backoff_base_seconds"],
        logger=logger,
    )


def fetch_weather(cfg: dict[str, Any]) -> dict[str, Any]:
    """Fetch hourly weather for the configured city from Open-Meteo (UTC)."""
    http = cfg["http"]
    weather = cfg["sources"]["weather"]
    params = {
        "latitude": cfg["city"]["latitude"],
        "longitude": cfg["city"]["longitude"],
        "hourly": ",".join(weather["hourly_fields"]),
        "past_days": weather["past_days"],
        "forecast_days": weather["forecast_days"],
        "timezone": "UTC",  # keep the whole lake in UTC
    }
    return fetch_json(
        weather["base_url"],
        params=params,
        timeout=http["timeout_seconds"],
        max_retries=http["max_retries"],
        backoff_base=http["backoff_base_seconds"],
        logger=logger,
    )


# --------------------------------------------------------------------------- #
# Offline sample support (no network; used for demos and by the test suite)
# --------------------------------------------------------------------------- #
def _load_sample(name: str) -> dict[str, Any]:
    path = SAMPLE_DIR / name
    with path.open("r", encoding="utf-8") as fh:
        return json.load(fh)


def retime_status_payload(
    payload: dict[str, Any], run_dt: datetime, offset_minutes: int
) -> dict[str, Any]:
    """Shift a sample GBFS status payload so snapshots land on the run date.

    Only used in ``--offline`` mode: sample payloads carry fixed historical
    timestamps, which would otherwise fall outside today's partition.
    """
    out = copy.deepcopy(payload)
    epoch = int((run_dt - timedelta(minutes=offset_minutes)).timestamp())
    out["last_updated"] = epoch
    for station in out.get("data", {}).get("stations", []):
        if station.get("last_reported") is not None:
            station["last_reported"] = epoch
    return out


def retime_weather_payload(payload: dict[str, Any], run_day: date) -> dict[str, Any]:
    """Rewrite the sample weather payload's hourly time axis onto the run date."""
    out = copy.deepcopy(payload)
    hours = len(out["hourly"]["time"])
    start = datetime.combine(run_day, time(0, 0))
    out["hourly"]["time"] = [
        (start + timedelta(hours=h)).strftime("%Y-%m-%dT%H:%M") for h in range(hours)
    ]
    return out


# --------------------------------------------------------------------------- #
# Landing
# --------------------------------------------------------------------------- #
def land_payload(
    payload: dict[str, Any],
    source: str,
    bronze_root: str,
    run_dt: datetime,
    origin: str,
) -> Path:
    """Write one raw payload + sidecar metadata into its bronze partition."""
    part_dir = partition_path(bronze_root, source, run_dt.date())
    file_name = f"{source}_{run_dt:%Y%m%dT%H%M%SZ}.json"
    target = part_dir / file_name
    atomic_write_json(payload, target)
    write_sidecar_metadata(
        target,
        {
            "source": source,
            "origin": origin,  # URL for live pulls, file path for offline samples
            "ingested_at_utc": utc_now().isoformat(),
            "pipeline": "urban-mobility-weather-correlator",
            "layer": "bronze",
        },
    )
    logger.info("Landed %s -> %s", source, target)
    return target


def ingest(cfg: dict[str, Any], run_dt: datetime, offline: bool) -> int:
    """Ingest all sources. Returns the number of failed sources."""
    bronze_root = cfg["lake"]["bronze_root"]
    failures = 0

    if offline:
        logger.info("OFFLINE mode: ingesting bundled sample payloads (re-timed).")
        # Two status snapshots one hour apart so activity deltas are derivable.
        jobs: list[tuple[str, Callable[[], dict[str, Any]], str, datetime]] = [
            (SRC_STATION_INFO, lambda: _load_sample("station_information.json"),
             str(SAMPLE_DIR), run_dt),
            (SRC_STATION_STATUS,
             lambda: retime_status_payload(_load_sample("station_status_t0.json"), run_dt, 60),
             str(SAMPLE_DIR), run_dt - timedelta(hours=1)),
            (SRC_STATION_STATUS,
             lambda: retime_status_payload(_load_sample("station_status_t1.json"), run_dt, 0),
             str(SAMPLE_DIR), run_dt),
            (SRC_WEATHER,
             lambda: retime_weather_payload(_load_sample("weather.json"), run_dt.date()),
             str(SAMPLE_DIR), run_dt),
        ]
    else:
        mobility = cfg["sources"]["mobility"]
        weather = cfg["sources"]["weather"]
        jobs = [
            (SRC_STATION_INFO, lambda: fetch_station_information(cfg),
             mobility["station_information_url"], run_dt),
            (SRC_STATION_STATUS, lambda: fetch_station_status(cfg),
             mobility["station_status_url"], run_dt),
            (SRC_WEATHER, lambda: fetch_weather(cfg), weather["base_url"], run_dt),
        ]

    for source, producer, origin, land_dt in jobs:
        try:
            land_payload(producer(), source, bronze_root, land_dt, origin)
        except (FetchError, OSError, json.JSONDecodeError, KeyError) as exc:
            failures += 1
            logger.error("Ingestion FAILED for %s: %s", source, exc)

    return failures


def resolve_run_datetime(date_arg: str | None) -> datetime:
    """Resolve the logical run timestamp (UTC).

    Precedence: --date CLI arg > PIPELINE_DATE env var > now(UTC).
    A pure date resolves to 12:00 UTC so re-timed offline snapshots sit
    mid-partition rather than on a boundary.
    """
    raw = date_arg or os.getenv("PIPELINE_DATE")
    if raw:
        day = date.fromisoformat(raw)
        return datetime.combine(day, time(12, 0), tzinfo=timezone.utc)
    return utc_now()


def main(argv: list[str] | None = None) -> int:
    """CLI entry point."""
    parser = argparse.ArgumentParser(description="Bronze layer: raw API ingestion")
    parser.add_argument("--config", default=str(DEFAULT_CONFIG_PATH))
    parser.add_argument("--date", help="Logical run date YYYY-MM-DD (default: today UTC)")
    parser.add_argument(
        "--offline", action="store_true",
        help="Use bundled sample payloads instead of live APIs (no network).",
    )
    args = parser.parse_args(argv)

    cfg = load_config(args.config)
    run_dt = resolve_run_datetime(args.date)
    logger.info("=== Bronze ingestion starting (run ts %s) ===", run_dt.isoformat())

    failures = ingest(cfg, run_dt, offline=args.offline)
    if failures:
        logger.error("Bronze finished with %d failed source(s).", failures)
        return 1
    logger.info("=== Bronze ingestion completed successfully ===")
    return 0


if __name__ == "__main__":
    sys.exit(main())
