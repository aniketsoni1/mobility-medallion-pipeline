# Urban Mobility & Weather Correlator

A serverless **Medallion Architecture** data pipeline that correlates NYC
bike-share availability with weather — built with **Python 3.11 + DuckDB**,
orchestrated entirely by **GitHub Actions**, using only free, keyless public
APIs. No cloud account, no secrets, no paid services.

**Business questions it answers:** Does rain reduce bike-share usage? Which
stations are most weather-sensitive? How does station activity move with
temperature, hour of day and precipitation?

## Architecture

```mermaid
flowchart LR
    A[CitiBike GBFS<br/>station info + status] --> B
    A2[Open-Meteo<br/>hourly weather] --> B
    B[Bronze<br/>raw JSON<br/>year=/month=/day=] --> C
    C[Silver — DuckDB<br/>flatten · cast · dedupe<br/>quality rules · hourly weather join<br/>ZSTD Parquet] --> D
    C --> Q[Quarantine + DQ report]
    D[Gold — DuckDB<br/>4 BI-ready tables<br/>Parquet + CSV] --> E[BI tools / DuckDB SQL]
    GH[GitHub Actions<br/>daily cron 06:00 UTC] -.orchestrates.-> B & C & D
```

| Layer | What happens | Output |
|---|---|---|
| **Bronze** | Raw API payloads landed unmodified, hive-partitioned, atomic writes, retry + exponential backoff, `.meta.json` lineage sidecars | `data/bronze/<source>/year=/month=/day=/*.json` |
| **Silver** | DuckDB flattens nested JSON, enforces schema (`TRY_CAST`), dedupes, quarantines rule violations *with reasons*, derives station metrics, joins hourly weather (UTC) | `data/silver/date=*/station_weather_hourly.parquet` + quarantine + DQ report |
| **Gold** | Deterministic full rebuild of 4 analytics tables (idempotent overwrite) | `data/gold/*.{parquet,csv}` + `dq_report.md` |

## Data sources (free, no auth)

- **CitiBike GBFS** — `station_information` (names, coordinates, capacity) and
  `station_status` (live bikes/docks per station). Trip-level data isn't
  available as a live public API, so the pipeline derives an **activity
  proxy** — `abs(Δ bikes)` between consecutive snapshots ≈ rentals + returns.
- **Open-Meteo** — hourly temperature, precipitation, rain, wind, humidity and
  WMO weather code for the configured coordinates.

Any GBFS-compliant city (Divvy, Capital Bikeshare, Bay Wheels, …) works by
editing two URLs and the coordinates in `config/config.yaml`.

## Repository layout

```
mobility-medallion-pipeline/
├── .github/workflows/medallion.yml   # daily cron + dispatch, tests, 3 layers,
│                                     # artifacts, auto-issue on failure
├── config/config.yaml                # city, URLs, lake paths, DQ thresholds
├── src/
│   ├── bronze_ingest.py              # raw ingestion (+ --offline sample mode)
│   ├── silver_clean.py               # DuckDB clean/validate/conform
│   ├── gold_aggregate.py             # business aggregates
│   ├── quality/                      # declarative rules + Markdown DQ report
│   └── utils/                        # config, HTTP retry, lake I/O, logging
├── sample_data/payloads/             # bundled fixtures (offline mode + tests)
├── tests/                            # pytest: unit + end-to-end on fixtures
├── scripts/                          # run_local.sh, analyst sample_queries.sql
├── docs/                             # architecture, data dictionary, runbook
├── Makefile · requirements.txt · pyproject.toml · .env.example
```

## Quick start

```bash
git clone <your-fork> && cd mobility-medallion-pipeline
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

python -m pytest                    # 16 tests, all offline

# Option A — live data (needs internet, still no keys)
make pipeline

# Option B — bundled sample data (zero network)
make pipeline-offline

duckdb -c ".read scripts/sample_queries.sql"   # explore the Gold layer
```

Each layer is also independently runnable:
`python -m src.bronze_ingest [--offline] [--date YYYY-MM-DD]`,
`python -m src.silver_clean [--date ...]`, `python -m src.gold_aggregate`.

## GitHub Actions

Push to GitHub and the workflow in `.github/workflows/medallion.yml` is live —
no setup, no secrets. It runs daily at 06:00 UTC (plus manual *Run workflow*
with an optional offline toggle) and, in order: installs cached dependencies,
runs the test suite as a quality gate, executes Bronze → Silver → Gold,
uploads `gold-analytical-data` and `quality-reports-and-logs` artifacts
(7-day retention), and on any failure opens a labeled GitHub Issue assigned
to the repo owner with a link to the run. Permissions are least-privilege
(`contents: read`, `issues: write`).

> Note: scheduled workflows only trigger on the default branch, and GitHub
> pauses cron schedules after ~60 days of repo inactivity — a manual dispatch
> reactivates them.

## Gold outputs

| Table | Grain | Highlights |
|---|---|---|
| `daily_weather_mobility_summary` | day | avg temp, total precip, active stations, avg utilization, activity, **weather severity** (Dry/Light Rain/Rainy/Severe) |
| `station_weather_impact` | station | dry vs wet utilization & activity, drop-off %, **impact score 0–100**, impact rank |
| `fact_hourly_station_weather` | hour × station | full weather + mobility metrics side by side — point your BI tool here |
| `data_quality_summary` | run | processed/rejected/passed counts, rejects by rule, null counts, join coverage, PASS/WARN/FAIL |

Example insight from the sample data (`station_weather_impact.csv`):

| station_name | util. dry | util. wet | change | impact_score |
|---|---|---|---|---|
| Lafayette St & E 8 St | 0.893 | 0.714 | −0.179 | 17.9 |
| W 21 St & 6 Ave | 0.333 | 0.200 | −0.133 | 13.3 |
| Pier 40 - Hudson River Park | 0.257 | 0.343 | +0.086 | 8.6 |

Read: when rain starts, commuter stations empty out (fewer rentals *into*
them, bikes accumulate elsewhere) — exactly the correlation the project is
designed to surface, and it grows more statistically meaningful every
scheduled run as history accumulates.

## Data quality

Declarative rules (`src/quality/checks.py`): missing station IDs, negative
bike/dock counts, future timestamps, invalid coordinates. Violating rows are
**quarantined with a reason**, never dropped; duplicates are removed on
`(station_id, last_reported_ts)`; weather hours missing temperature or
precipitation are counted; weather join coverage is measured. Every run emits
`dq_<date>.md` + `.json`, feeds the Gold `data_quality_summary` table, and
sets a PASS/WARN/FAIL status (FAIL exits non-zero → CI alert issue).

## Documentation

`docs/architecture.md` (design decisions, idempotency, lake layout) ·
`docs/data_dictionary.md` (every column, every table) · `docs/runbook.md`
(operations, troubleshooting, changing cities).

## Future enhancements

Multi-city ingestion fan-out; incremental Gold (process only changed
partitions); anomaly detection on activity drops; dbt or SQLMesh for the
transform layer; Evidence.dev dashboard published via GitHub Pages; real S3 +
lifecycle policies; data contracts on the GBFS schema.

## Skills demonstrated

Medallion/lakehouse design · DuckDB SQL (unnest, window functions, QUALIFY,
FILTER aggregates) · idempotent partitioned ETL · declarative data quality
with quarantine + reporting · retry/backoff API ingestion · CI/CD
orchestration with least-privilege GitHub Actions · pytest with deterministic
fixtures · config-driven, documented, portfolio-ready engineering.
