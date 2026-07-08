# Data Dictionary

## Bronze (raw JSON, exactly as received)

| Source folder | Feed | Content |
|---|---|---|
| `citibike_station_information` | GBFS station_information | Station dimension: `station_id`, `name`, `lat`, `lon`, `capacity` |
| `citibike_station_status` | GBFS station_status | Live snapshots: `station_id`, `num_bikes_available`, `num_docks_available`, `is_renting`, `is_returning`, `last_reported` (epoch s) |
| `openmeteo_weather` | Open-Meteo forecast API | Parallel hourly arrays: `time`, `temperature_2m`, `precipitation`, `rain`, `wind_speed_10m`, `relative_humidity_2m`, `weather_code` |

Each raw file has a `.meta.json` sidecar (source, origin URL, ingestion
timestamp) — lineage without modifying the payload.

## Silver — `station_weather_hourly.parquet` (grain: station × snapshot)

| Column | Type | Description |
|---|---|---|
| station_id | VARCHAR | GBFS station identifier |
| station_name | VARCHAR | Station display name |
| latitude / longitude | DOUBLE | Validated coordinates |
| bikes_available | INTEGER | Bikes docked at snapshot time |
| docks_available | INTEGER | Free docks at snapshot time |
| capacity | INTEGER | Station capacity; falls back to bikes+docks when feed value is 0/NULL |
| is_renting / is_returning | INTEGER | Operational flags (0/1) |
| snapshot_ts | TIMESTAMP | `last_reported`, UTC |
| snapshot_hour | TIMESTAMP | `date_trunc('hour', snapshot_ts)` — the join key to weather |
| snapshot_date | DATE | Partition date |
| utilization_rate | DOUBLE | `bikes_available / capacity` (dock occupancy, 0–1) |
| bikes_delta | INTEGER | Change in bikes vs the station's previous snapshot |
| activity_proxy | INTEGER | `abs(bikes_delta)` ≈ rentals + returns between snapshots |
| station_status | VARCHAR | active / partial / offline (from renting+returning flags) |
| temperature_c | DOUBLE | Hourly air temperature (°C) |
| precipitation_mm | DOUBLE | Hourly precipitation (mm) |
| rain_mm | DOUBLE | Hourly rain component (mm) |
| wind_speed_kmh | DOUBLE | Hourly wind speed (km/h) |
| humidity_pct | DOUBLE | Relative humidity (%) |
| weather_code | INTEGER | WMO weather code |
| hour_weather_condition | VARCHAR | `wet` if precipitation > 0.2 mm, else `dry`; NULL if no weather match |

`quarantine.parquet` = the same staged columns plus `reject_reason`
(one of the rule names below).

### Quality rules (first match wins)

| Rule | Rejects rows where |
|---|---|
| missing_station_id | station_id NULL/blank |
| invalid_bike_count | bikes_available NULL or negative |
| invalid_dock_count | docks_available NULL or negative |
| future_timestamp | last_reported > now + 60 min |
| missing_or_invalid_coordinates | lat/lon NULL or out of range (±90/±180) |

## Gold

### `daily_weather_mobility_summary` (grain: day)

| Column | Description |
|---|---|
| date | Calendar date (UTC) |
| avg_temperature_c | Mean temp across observed hours |
| total_precipitation_mm | Sum of hourly precipitation (hour-deduplicated) |
| max_wind_speed_kmh | Daily max hourly wind |
| active_stations | Distinct stations with valid snapshots |
| avg_utilization_rate | Fleet-mean dock occupancy |
| total_activity_proxy | Sum of station activity proxies |
| snapshot_rows | Valid Silver rows that day |
| weather_severity | Dry / Light Rain / Rainy / Severe / Unknown (config thresholds) |

### `station_weather_impact` (grain: station)

| Column | Description |
|---|---|
| avg_utilization_dry / _wet | Mean occupancy during dry vs wet hours |
| avg_activity_dry / _wet | Mean activity proxy during dry vs wet hours |
| dry_observations / wet_observations | Sample sizes behind the averages |
| utilization_change_wet | wet − dry occupancy (negative = emptier when raining) |
| activity_change_wet | wet − dry activity |
| activity_dropoff_pct | % decline in activity during wet hours |
| impact_score | 0–100: `100 × abs(utilization_change_wet)` |
| impact_rank | 1 = most weather-sensitive station |

### `fact_hourly_station_weather` (grain: hour × station)

Mobility metrics (`avg_bikes_available`, `avg_docks_available`, `capacity`,
`avg_utilization_rate`, `activity_proxy`, `snapshots_in_hour`) side by side
with that hour's weather (`temperature_c`, `precipitation_mm`, `rain_mm`,
`wind_speed_kmh`, `humidity_pct`, `weather_code`, `hour_weather_condition`).
This is the table to point a BI tool at.

### `data_quality_summary` (grain: pipeline run date)

`records_processed`, `duplicates_removed`, `records_rejected`,
`records_passed`, `weather_hours`, `join_coverage_pct`, `reject_pct`,
`rejects_by_rule` (JSON), `null_counts` (JSON), `validation_status`
(PASS / WARN / FAIL), `generated_at_utc`.
