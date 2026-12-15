"""JSON file I/O using Pydantic v2 contracts for validation and serialization."""

import logging
from pathlib import Path

from api_ingestion_service.dead_letter import (
    ValidationBatchResult,
    partition_subscriber_records,
)
from api_ingestion_service.models import (
    ChurnSummary,
    RawSubscriberPageEnvelope,
    SubscriberRecord,
)

logger = logging.getLogger(__name__)


def load_subscribers_with_dlq(
    input_path: Path,
    *,
    request_id: str | None = None,
) -> ValidationBatchResult:
    """Read a subscriber JSON payload, partitioning valid and malformed records.

    The outer page envelope is validated strictly (raising ``ValidationError``
    if corrupt), while individual subscriber items are validated per-record so
    a single malformed row is quarantined rather than failing the whole file.

    Args:
        input_path: Path to the subscriber JSON file.
        request_id: Optional correlation ID attached to dead-letter entries.

    Returns:
        ``ValidationBatchResult`` containing valid records and PII-scrubbed
        dead-letter records.

    Raises:
        FileNotFoundError: If input_path does not exist.
        pydantic.ValidationError: If the outer page envelope violates schema.
    """
    logger.info("Loading subscriber payload from %s", input_path)
    raw_json = input_path.read_text(encoding="utf-8")
    envelope = RawSubscriberPageEnvelope.model_validate_json(raw_json)
    result = partition_subscriber_records(
        envelope.subscribers,
        source="local_json",
        request_id=request_id,
        page_number=envelope.page,
    )

    logger.info(
        "Loaded %d valid subscriber records and %d dead-letter record(s) (page %d/%d)",
        len(result.valid_records),
        len(result.dead_letters),
        envelope.page,
        envelope.total_pages,
    )
    return result


def load_subscribers(input_path: Path) -> list[SubscriberRecord]:
    """Read and validate subscriber records from a JSON payload file.

    Args:
        input_path: Path to the subscriber JSON file.

    Returns:
        List of validated, PII-free SubscriberRecord instances.

    Raises:
        FileNotFoundError: If input_path does not exist.
        pydantic.ValidationError: If the outer page envelope violates schema.
    """
    result = load_subscribers_with_dlq(input_path)
    return list(result.valid_records)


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
