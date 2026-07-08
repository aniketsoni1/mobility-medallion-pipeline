"""Data-lake I/O helpers: hive partitioning and atomic, idempotent writes."""
from __future__ import annotations

import json
import os
import tempfile
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any


def utc_now() -> datetime:
    """Timezone-aware current UTC timestamp."""
    return datetime.now(timezone.utc)


def partition_path(root: str | Path, source: str, day: date) -> Path:
    """Build a hive-style partition path: ``root/source/year=/month=/day=``.

    This mirrors an S3 object layout so the project could be lifted onto real
    object storage without changing the folder semantics.
    """
    return (
        Path(root)
        / source
        / f"year={day:%Y}"
        / f"month={day:%m}"
        / f"day={day:%d}"
    )


def atomic_write_json(payload: Any, path: str | Path) -> Path:
    """Write JSON atomically (temp file + rename) so a crash mid-write can
    never leave a truncated file in the lake. Re-running with the same target
    path simply replaces the file — writes are idempotent.
    """
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=target.parent, suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, separators=(",", ":"))
        os.replace(tmp_name, target)  # atomic on POSIX
    except BaseException:
        Path(tmp_name).unlink(missing_ok=True)
        raise
    return target


def write_sidecar_metadata(data_file: str | Path, meta: dict[str, Any]) -> Path:
    """Persist ingestion metadata *next to* a raw file (``<file>.meta.json``).

    Bronze payloads must stay byte-identical to what the API returned, so
    lineage metadata lives in a sidecar instead of being injected into them.
    """
    data_file = Path(data_file)
    return atomic_write_json(meta, data_file.with_suffix(data_file.suffix + ".meta.json"))
