# Architecture

## End-to-end flow

```mermaid
flowchart LR
    A[CitiBike GBFS<br/>station_information] --> B
    A2[CitiBike GBFS<br/>station_status] --> B
    A3[Open-Meteo<br/>hourly weather] --> B
    B[Bronze<br/>raw JSON, hive-partitioned<br/>+ .meta.json sidecars] --> C
    C[Silver — DuckDB<br/>flatten, cast, dedupe,<br/>quality rules, weather join<br/>ZSTD Parquet] --> D
    C --> Q[Quarantine parquet<br/>+ DQ report md/json]
    D[Gold — DuckDB<br/>4 analytics tables<br/>Parquet + CSV] --> E[BI / DuckDB SQL /<br/>GitHub artifacts]
    GH[GitHub Actions<br/>daily cron + dispatch] -.orchestrates.-> B & C & D
```

The pipeline runs daily on GitHub Actions: tests gate the run, each layer is
an explicit step, Gold outputs and DQ reports are published as artifacts, and
a failure automatically opens an assigned GitHub Issue.

## Why station snapshots instead of trips?

Live trip-level bike-share data is not publicly available in real time (trip
files are published monthly, and not via a stable no-auth API). GBFS
`station_status` *is* real-time and keyless, so the pipeline models mobility
from station snapshots and derives an **activity proxy**: the absolute change
in bikes at a station between consecutive snapshots approximates rentals +
returns. This keeps the project fully reproducible with zero credentials
while still answering the weather-vs-usage questions.

## Why DuckDB?

- Zero infrastructure: an in-process OLAP engine — no warehouse to provision,
  free to run inside a GitHub Actions runner.
- Native lake I/O: `read_json_auto` flattens nested GBFS/Open-Meteo JSON,
  `read_parquet` + `COPY ... (FORMAT PARQUET, COMPRESSION ZSTD)` handle the
  columnar layer; hive-style globs (`date=*/`) are understood out of the box.
- Real SQL: window functions (`lag` for snapshot deltas, `qualify` for
  dedupe), `FILTER` aggregates for dry-vs-wet comparisons, `try_cast` for
  schema enforcement that degrades to quarantine instead of crashing.

## Why GitHub Actions?

It is a free, serverless orchestrator with cron scheduling, manual dispatch,
dependency caching, artifact storage and alerting (issue creation) built in —
the same responsibilities Airflow/Dagster would carry, without any hosting.
The workflow uses least-privilege permissions (`contents: read`,
`issues: write`) and a concurrency group so runs never overlap.

## Data lake layout (mock S3)

```
data/
├── bronze/                                  # immutable raw zone (append-only)
│   ├── citibike_station_information/year=YYYY/month=MM/day=DD/*.json (+ .meta.json)
│   ├── citibike_station_status/year=YYYY/month=MM/day=DD/*.json      (+ .meta.json)
│   └── openmeteo_weather/year=YYYY/month=MM/day=DD/*.json            (+ .meta.json)
├── silver/                                  # conformed zone
│   ├── date=YYYY-MM-DD/station_weather_hourly.parquet
│   ├── date=YYYY-MM-DD/quarantine.parquet
│   └── _quality/dq_YYYY-MM-DD.{json,md}
└── gold/                                    # consumption zone (flat, BI-ready)
    ├── daily_weather_mobility_summary.{parquet,csv}
    ├── station_weather_impact.{parquet,csv}
    ├── fact_hourly_station_weather.{parquet,csv}
    ├── data_quality_summary.{parquet,csv}
    └── dq_report.md
```

Partition keys are directory names (`year=`, `month=`, `day=`, `date=`), so
the tree maps 1:1 onto S3/GCS object prefixes if the project is lifted to the
cloud — only the root path changes.

## Idempotency

- **Bronze** is append-only with timestamped filenames; writes are atomic
  (temp file + rename), so a crash can never leave truncated JSON. Re-running
  simply lands a fresh snapshot — raw history is preserved by design.
- **Silver** processes one date partition and fully overwrites it. Within the
  run, snapshots are deduplicated on `(station_id, last_reported_ts)`, so
  overlapping Bronze pulls collapse to one row.
- **Gold** is a deterministic full rebuild from all Silver partitions; every
  run overwrites the same output files. Same inputs → same outputs, no
  duplicates, no drift.

## Data quality enforcement

Rules live in `src/quality/checks.py` as declarative (name, SQL predicate,
description) tuples — adding a rule is one list entry. Silver composes them
into a CASE expression: each row gets the first rule it violates as
`reject_reason` and moves to `quarantine.parquet`; nothing is silently
dropped. Run-level metrics (row counts, rejects by rule, null counts, weather
join coverage, duplicate count) are written as JSON + Markdown, surfaced in
the Gold `data_quality_summary` table, and gate the run status
(PASS / WARN / FAIL — zero valid rows fails the job).
