"""Structured logging shared by all pipeline stages.

Logs go to stdout (visible in GitHub Actions step logs) and to a daily file
under ``logs/`` (uploaded as a CI artifact for post-mortems).
"""
from __future__ import annotations

import logging
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

_FORMAT = "%(asctime)s | %(levelname)-7s | %(name)s | %(message)s"


def get_logger(name: str) -> logging.Logger:
    """Return a logger with console + file handlers (idempotent).

    Args:
        name: Logger name, typically the module name.
    """
    logger = logging.getLogger(name)
    if logger.handlers:  # already configured — avoid duplicate handlers
        return logger

    level = os.getenv("LOG_LEVEL", "INFO").upper()
    logger.setLevel(level)
    formatter = logging.Formatter(_FORMAT)

    console = logging.StreamHandler(sys.stdout)
    console.setFormatter(formatter)
    logger.addHandler(console)

    try:
        log_dir = Path(os.getenv("LOG_DIR", "logs"))
        log_dir.mkdir(parents=True, exist_ok=True)
        day = datetime.now(timezone.utc).strftime("%Y%m%d")
        file_handler = logging.FileHandler(log_dir / f"pipeline_{day}.log")
        file_handler.setFormatter(formatter)
        logger.addHandler(file_handler)
    except OSError:  # read-only FS etc. — console logging is enough
        logger.warning("Could not create log file; continuing with console only.")

    logger.propagate = False
    return logger
