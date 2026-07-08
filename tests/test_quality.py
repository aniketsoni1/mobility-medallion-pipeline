"""Unit tests for the declarative quality-rule machinery."""
from __future__ import annotations

import duckdb

from src.quality.checks import (
    count_by_rule,
    null_counts,
    reject_reason_case,
    snapshot_rules,
)


def test_reject_case_orders_rules_first_match_wins():
    rules = snapshot_rules(max_future_minutes=60)
    case = reject_reason_case(rules)
    # All rule names appear, missing_station_id first (highest precedence).
    assert case.index("missing_station_id") < case.index("invalid_bike_count")
    for rule in rules:
        assert rule.name in case


def test_count_by_rule_and_null_counts():
    con = duckdb.connect()
    con.execute("""
        CREATE TABLE t AS SELECT * FROM (VALUES
            ('A', 5, 5, now()::TIMESTAMP, 40.7, -74.0),
            (NULL, 3, 3, now()::TIMESTAMP, 40.7, -74.0),
            ('B', -1, 3, now()::TIMESTAMP, 40.7, -74.0),
            ('C', 2, 2, now()::TIMESTAMP + INTERVAL 2 DAY, 40.7, -74.0)
        ) AS v(station_id, bikes_available, docks_available,
               last_reported_ts, latitude, longitude);
    """)
    rules = snapshot_rules(max_future_minutes=60)
    counts = count_by_rule(con, "t", rules)
    assert counts["missing_station_id"] == 1
    assert counts["invalid_bike_count"] == 1
    assert counts["future_timestamp"] == 1
    assert counts["missing_or_invalid_coordinates"] == 0

    nulls = null_counts(con, "t", ["station_id", "bikes_available"])
    assert nulls == {"station_id": 1, "bikes_available": 0}
