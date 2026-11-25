"""Centralized logging configuration for the API ingestion service."""

import logging
import sys


def configure_logging(level: str = "INFO") -> None:
    """Configure root logging with a consistent, structured format.

    Args:
        level: Logging level name (for example, "DEBUG", "INFO", or "WARNING").
    """
    level_map = logging.getLevelNamesMapping()
    numeric_level = level_map.get(level.upper(), logging.INFO)

    logging.basicConfig(
        level=numeric_level,
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
        stream=sys.stderr,
        force=True,
    )
