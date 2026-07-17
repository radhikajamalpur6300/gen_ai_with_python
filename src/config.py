"""Configuration helpers for the e-commerce data pipeline."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Final

PROJECT_ROOT: Final[Path] = Path(__file__).resolve().parents[1]
DATA_DIR: Final[Path] = PROJECT_ROOT / "data"
RAW_DATA_DIR: Final[Path] = DATA_DIR / "raw"
PROCESSED_DATA_DIR: Final[Path] = DATA_DIR / "processed"
DEFAULT_LOG_LEVEL: Final[int] = logging.INFO


def configure_logging(log_level: int = DEFAULT_LOG_LEVEL) -> None:
    """Configure the application's logging format and level."""
    logging.basicConfig(
        level=log_level,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )
