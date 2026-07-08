"""Configuration loading.

The whole pipeline is configuration-driven: city, source URLs, lake paths and
quality thresholds all come from ``config/config.yaml``. Code never hardcodes
them, which is what makes switching cities/feeds a one-file change.
"""
from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml

DEFAULT_CONFIG_PATH = Path("config/config.yaml")

REQUIRED_SECTIONS = ("city", "sources", "http", "lake", "quality", "analytics")


class ConfigError(RuntimeError):
    """Raised when the config file is missing or structurally invalid."""


def load_config(path: str | Path = DEFAULT_CONFIG_PATH) -> dict[str, Any]:
    """Load and validate the YAML config.

    Args:
        path: Path to the YAML configuration file.

    Returns:
        Parsed configuration dictionary.

    Raises:
        ConfigError: If the file is missing or a required section is absent.
    """
    p = Path(path)
    if not p.exists():
        raise ConfigError(
            f"Config file not found: {p.resolve()} — run from the repo root "
            "or pass --config explicitly."
        )
    with p.open("r", encoding="utf-8") as fh:
        cfg: dict[str, Any] = yaml.safe_load(fh)

    missing = [s for s in REQUIRED_SECTIONS if s not in cfg]
    if missing:
        raise ConfigError(f"Config is missing required sections: {missing}")
    return cfg
