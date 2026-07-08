"""Render data quality results as a human-readable Markdown report."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any


def render_markdown(dq: dict[str, Any]) -> str:
    """Turn a DQ metrics dict (see silver_clean.py) into Markdown."""
    lines = [
        f"# Data Quality Report — {dq.get('run_date', 'unknown')}",
        "",
        f"**Status:** `{dq.get('status', 'UNKNOWN')}`",
        "",
        "## Volume",
        "",
        f"- Raw snapshot rows read: **{dq.get('raw_snapshot_rows', 0)}**",
        f"- Duplicates removed: **{dq.get('duplicates_removed', 0)}**",
        f"- Rows quarantined: **{dq.get('rejected_rows', 0)}**",
        f"- Rows passed to Silver: **{dq.get('passed_rows', 0)}**",
        f"- Weather hours available: **{dq.get('weather_hours', 0)}**",
        f"- Weather join coverage: **{dq.get('join_coverage_pct', 0)}%**",
        "",
        "## Rejections by rule",
        "",
        "| Rule | Rejected rows |",
        "|---|---|",
    ]
    for rule, count in sorted(dq.get("rejects_by_rule", {}).items()):
        lines.append(f"| {rule} | {count} |")

    lines += ["", "## Null counts (passed rows)", "", "| Column | Nulls |", "|---|---|"]
    for col, count in sorted(dq.get("null_counts", {}).items()):
        lines.append(f"| {col} | {count} |")

    if dq.get("warnings"):
        lines += ["", "## Warnings", ""]
        lines += [f"- {w}" for w in dq["warnings"]]

    lines.append("")
    return "\n".join(lines)


def write_report(dq: dict[str, Any], md_path: str | Path, json_path: str | Path) -> None:
    """Persist the DQ result as both Markdown (humans) and JSON (Gold layer)."""
    md_path, json_path = Path(md_path), Path(json_path)
    md_path.parent.mkdir(parents=True, exist_ok=True)
    json_path.parent.mkdir(parents=True, exist_ok=True)
    md_path.write_text(render_markdown(dq), encoding="utf-8")
    json_path.write_text(json.dumps(dq, indent=2, default=str), encoding="utf-8")
