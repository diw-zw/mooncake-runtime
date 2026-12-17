"""Logging helpers for mooncake-runtime."""

from __future__ import annotations

import logging
import sys


def init_logger(name: str) -> logging.Logger:
    """Return a namespaced logger using the process-wide configuration."""

    return logging.getLogger(name)


def configure_logging(level: str = "INFO") -> None:
    """Configure console logging; sidecars usually log to stdout only."""

    logging.basicConfig(
        level=level.upper(),
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        stream=sys.stdout,
    )

