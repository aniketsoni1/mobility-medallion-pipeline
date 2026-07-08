"""Data quality rules applied in the Silver layer.

Each rule is a named SQL predicate that identifies *bad* rows. Rules are
declarative data — Silver composes them into a single CASE expression so a
row is tagged with the first rule it violates and quarantined with a reason,
never silently dropped.
"""
from __future__ import annotations

from dataclasses import dataclass

import duckdb


@dataclass(frozen=True)
class QualityRule:
    """A named validation rule.

    Attributes:
        name: Stable identifier that appears in quarantine output and reports.
        predicate: SQL boolean expression that is TRUE for INVALID rows.
        description: Human-readable explanation for docs/reports.
    """

    name: str
    predicate: str
    description: str


def snapshot_rules(max_future_minutes: int = 60) -> list[QualityRule]:
    """Rules for joined station snapshots (status + station dimension).

    Args:
        max_future_minutes: Tolerance before a timestamp counts as "future".
    """
    return [
        QualityRule(
            "missing_station_id",
            "station_id IS NULL OR trim(station_id) = ''",
            "Snapshot has no station identifier and cannot be joined or aggregated.",
        ),
        QualityRule(
            "invalid_bike_count",
            "bikes_available IS NULL OR bikes_available < 0",
            "Bike availability is missing or negative (corrupted feed value).",
        ),
        QualityRule(
            "invalid_dock_count",
            "docks_available IS NULL OR docks_available < 0",
            "Dock availability is missing or negative (corrupted feed value).",
        ),
        QualityRule(
            "future_timestamp",
            (
                "last_reported_ts > now()::TIMESTAMP "
                f"+ INTERVAL {max_future_minutes} MINUTE"
            ),
            "Snapshot claims to be reported in the future beyond tolerance.",
        ),
        QualityRule(
            "missing_or_invalid_coordinates",
            (
                "latitude IS NULL OR longitude IS NULL "
                "OR abs(latitude) > 90 OR abs(longitude) > 180"
            ),
            "Station has no valid coordinates (unknown station or corrupt dimension).",
        ),
    ]


def reject_reason_case(rules: list[QualityRule]) -> str:
    """Build a SQL CASE expression returning the first violated rule name."""
    whens = "\n        ".join(
        f"WHEN {r.predicate} THEN '{r.name}'" for r in rules
    )
    return f"CASE\n        {whens}\n        ELSE NULL END"


def count_by_rule(
    con: duckdb.DuckDBPyConnection, table: str, rules: list[QualityRule]
) -> dict[str, int]:
    """Count violations per rule against a table (for the DQ report)."""
    counts: dict[str, int] = {}
    for rule in rules:
        row = con.execute(
            f"SELECT count(*) FROM {table} WHERE {rule.predicate}"
        ).fetchone()
        counts[rule.name] = int(row[0]) if row else 0
    return counts


def null_counts(
    con: duckdb.DuckDBPyConnection, table: str, columns: list[str]
) -> dict[str, int]:
    """Null count per important column (observability metric)."""
    exprs = ", ".join(
        f'sum(CASE WHEN "{c}" IS NULL THEN 1 ELSE 0 END)::BIGINT AS "{c}"'
        for c in columns
    )
    row = con.execute(f"SELECT {exprs} FROM {table}").fetchdf()
    return {c: int(row[c].iloc[0]) for c in columns}
