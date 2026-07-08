# Runbook

## Run locally

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python -m pytest                      # quality gate

python -m src.bronze_ingest           # live APIs   (or: --offline)
python -m src.silver_clean            # today's partition (or: --date YYYY-MM-DD)
python -m src.gold_aggregate
```

Shortcuts: `./scripts/run_local.sh [--offline]`, or `make pipeline` /
`make pipeline-offline`.

## Inspect outputs

```bash
ls -R data/                                   # lake layout
cat data/gold/dq_report.md                    # latest DQ report
duckdb -c "SELECT * FROM 'data/gold/daily_weather_mobility_summary.parquet'"
duckdb -c ".read scripts/sample_queries.sql"  # analyst starter queries
```

In CI, download the `gold-analytical-data` and `quality-reports-and-logs`
artifacts from the run page (retained 7 days).

## Re-run a failed pipeline

The pipeline is idempotent at every layer, so the fix is always "run it
again":

- **CI:** Actions tab → Medallion ETL Pipeline → Run workflow (optionally
  tick *offline* to bypass the live APIs).
- **Locally, for a specific day:** `python -m src.silver_clean --date
  2026-07-06 && python -m src.gold_aggregate`. Silver overwrites that date's
  partition; Gold fully rebuilds. No duplicates are possible.
- Bronze re-runs land an extra snapshot in the same partition — safe, because
  Silver deduplicates on `(station_id, last_reported_ts)`.

## Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| Bronze exits 1, log shows `Failed to fetch ... after N attempts` | API outage / rate limit (429/5xx) — retries already happened | Re-run later; use `--offline` to keep developing |
| Bronze `Non-retryable HTTP 404` | Feed URL changed | Update the URL in `config/config.yaml` (GBFS URLs move occasionally; find the current one in the operator's `gbfs.json` index) |
| Silver: `No Bronze station_status files for <date>` | Bronze didn't run that day, or you're processing the wrong date | Run Bronze, or pass `--date` for the partition that exists |
| Silver log: `No weather files ... no weather match` | Weather source failed; run continued | Weather columns are NULL; DQ report shows low join coverage. Re-ingest weather and re-run Silver |
| DQ status `WARN` | Reject % or join coverage crossed thresholds in `config.yaml` | Read `data/silver/_quality/dq_<date>.md` — rejects are itemized by rule; inspect `quarantine.parquet` for the actual rows |
| DQ status `FAIL` (exit 1) | Zero valid rows — feed schema probably changed | Check a raw Bronze file; adjust the staging SQL in `src/silver_clean.py` |
| Gold: `No Silver partitions found` | Silver never succeeded | Fix Silver first; Gold reads `data/silver/date=*/` |
| CI failure issue was opened | Any step failed | The issue links the run; check the first red step's logs, then follow the row above that matches |

## Change city or data source

1. Edit `config/config.yaml`: set `city.latitude/longitude` and the two GBFS
   URLs (any GBFS-compliant system works — e.g. Capital Bikeshare, Divvy,
   Bay Wheels; look up their `gbfs.json` index for feed URLs).
2. No code changes are needed as long as the feed is GBFS 2.x.
3. Run `make pipeline-offline` once to confirm the machinery, then `make
   pipeline` for live data.

## Common API failure scenarios

- **GBFS TTL overlap:** two pulls within one feed TTL return identical
  `last_reported` values → handled by Silver dedupe.
- **Open-Meteo returns nulls for future hours:** expected; those hours simply
  don't match snapshots yet and are counted in
  `weather_hours_missing_metrics`.
- **Partial GBFS payload (missing fields):** `TRY_CAST` turns bad values into
  NULLs, which the quality rules quarantine with a reason instead of crashing.
