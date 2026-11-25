"""JSON file I/O and boundary parsing for subscriber payloads and churn reports."""

import json
import logging
from pathlib import Path
from typing import Any

from api_ingestion_service.models import ChurnSummary, SubscriberRecord

logger = logging.getLogger(__name__)


def _parse_optional_float(value: object) -> float | None:
    """Safely convert a raw JSON value into a float, returning None if invalid.

    Args:
        value: Raw value from JSON (number, numeric string, or None).

    Returns:
        Parsed float, or None when missing or unparseable.
    """
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int | float | str):
        try:
            return float(value)
        except ValueError:
            return None
    return None


def _parse_subscriber(raw: dict[str, Any]) -> SubscriberRecord:
    """Convert one raw subscriber dict into a typed, PII-free SubscriberRecord.

    Args:
        raw: Dictionary parsed from the incoming subscriber JSON payload.

    Returns:
        A normalized SubscriberRecord with PII fields excluded.
    """
    return SubscriberRecord(
        account_id=str(raw["account_id"]),
        plan_tier=str(raw["plan_tier"]),
        monthly_arpu=_parse_optional_float(raw.get("monthly_arpu")),
        tenure_months=int(raw["tenure_months"]),
        support_tickets_30d=int(raw["support_tickets_30d"]),
        dropped_call_rate=float(raw["dropped_call_rate"]),
        autopay_enabled=bool(raw["autopay_enabled"]),
        promo_expiring_days=int(raw["promo_expiring_days"]),
    )


def load_subscribers(input_path: Path) -> list[SubscriberRecord]:
    """Read and normalize subscriber records from a JSON payload file.

    Args:
        input_path: Path to the subscriber JSON file.

    Returns:
        List of normalized, PII-free SubscriberRecord instances.

    Raises:
        FileNotFoundError: If input_path does not exist.
        ValueError: If the JSON root or subscribers field has an unexpected shape.
    """
    logger.info("Loading subscriber payload from %s", input_path)
    with input_path.open("r", encoding="utf-8") as file:
        payload = json.load(file)

    if not isinstance(payload, dict):
        msg = f"Expected JSON object at root of {input_path}"
        raise ValueError(msg)

    raw_subscribers = payload.get("subscribers")
    if not isinstance(raw_subscribers, list):
        msg = f"Expected 'subscribers' list in {input_path}"
        raise ValueError(msg)

    subscribers = [_parse_subscriber(item) for item in raw_subscribers]
    logger.info("Loaded %d subscriber records", len(subscribers))
    return subscribers


def save_churn_summary(summary: ChurnSummary, output_path: Path) -> None:
    """Write the aggregated churn summary report to disk as formatted JSON.

    Args:
        summary: Computed ChurnSummary to persist.
        output_path: Destination file path for the JSON report.
    """
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8") as file:
        json.dump(summary.to_dict(), file, indent=2)

    logger.info(
        "Saved churn report to %s (flagged=%d, parse_errors=%d, rev_at_risk=%.2f)",
        output_path,
        summary.flagged_count,
        summary.parse_errors,
        summary.total_annual_rev_at_risk,
    )
