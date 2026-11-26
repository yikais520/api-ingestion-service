"""JSON file I/O using Pydantic v2 contracts for validation and serialization."""

import logging
from pathlib import Path

from api_ingestion_service.models import (
    ChurnSummary,
    SubscriberPageResponse,
    SubscriberRecord,
)

logger = logging.getLogger(__name__)


def load_subscribers(input_path: Path) -> list[SubscriberRecord]:
    """Read and validate subscriber records from a JSON payload file.

    Args:
        input_path: Path to the subscriber JSON file.

    Returns:
        List of validated, PII-free SubscriberRecord instances.

    Raises:
        FileNotFoundError: If input_path does not exist.
        pydantic.ValidationError: If the payload violates the API schema.
    """
    logger.info("Loading subscriber payload from %s", input_path)
    raw_json = input_path.read_text(encoding="utf-8")
    payload = SubscriberPageResponse.model_validate_json(raw_json)

    logger.info(
        "Loaded %d subscriber records (page %d/%d)",
        len(payload.subscribers),
        payload.page,
        payload.total_pages,
    )
    return list(payload.subscribers)


def save_churn_summary(summary: ChurnSummary, output_path: Path) -> None:
    """Write the aggregated churn summary report to disk as formatted JSON.

    Args:
        summary: Computed ChurnSummary to persist.
        output_path: Destination file path for the JSON report.
    """
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(summary.model_dump_json(indent=2), encoding="utf-8")

    logger.info(
        "Saved churn report to %s (flagged=%d, parse_errors=%d, rev_at_risk=%.2f)",
        output_path,
        summary.flagged_count,
        summary.parse_errors,
        summary.total_annual_rev_at_risk,
    )
