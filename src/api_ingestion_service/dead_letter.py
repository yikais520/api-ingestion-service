"""PII-safe dead-letter error handling for malformed subscriber records.

Instead of letting a single malformed subscriber record crash an entire batch
or leaking raw customer PII into error tables/files, this module:

1. Validates each record individually against ``SubscriberRecord``.
2. Scrubs failed records using an explicit allowlist of non-PII domain fields
   derived from ``SubscriberRecord.model_fields`` (recording only stripped key
   names, never values).
3. Captures structured Pydantic validation errors with ``include_input=False``
   so raw values cannot echo into error diagnostics.
4. Supports PostgreSQL persistence (via ``DeadLetterRepository``), bounded
   in-memory inspection (for stateless mode), and append-only JSONL sinks.
"""

import logging
import math
from collections import deque
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from pydantic import ValidationError

from api_ingestion_service.models import (
    DeadLetterRecord,
    DeadLetterRecordResponse,
    DeadLetterStatus,
    IngestionSource,
    PaginatedDeadLettersResponse,
    SubscriberRecord,
    ValidationErrorDetail,
)

logger = logging.getLogger(__name__)

# Explicit allowlist derived directly from the PII-free SubscriberRecord schema.
# Any key outside this set (customer_name, email, phone, ssn, address, etc.) is
# stripped before quarantine so schema drift can never leak PII into the DLQ.
ALLOWED_SUBSCRIBER_FIELDS: frozenset[str] = frozenset(
    SubscriberRecord.model_fields.keys()
)

_MAX_SAFE_STRING_LENGTH = 256
_MAX_ACCOUNT_ID_LENGTH = 128


@dataclass(frozen=True, slots=True)
class ValidationBatchResult:
    """Partitioned output of validating a sequence of raw subscriber records."""

    valid_records: tuple[SubscriberRecord, ...]
    dead_letters: tuple[DeadLetterRecord, ...]


def _sanitize_allowlisted_value(value: Any) -> Any:
    """Convert an allowlisted field value into a bounded, JSON-safe primitive."""
    if value is None or isinstance(value, bool | int | float):
        return value
    if isinstance(value, str):
        if len(value) > _MAX_SAFE_STRING_LENGTH:
            return f"{value[:_MAX_SAFE_STRING_LENGTH]}...[truncated]"
        return value
    return f"<redacted:{type(value).__name__}>"


def sanitize_dead_letter_payload(raw_record: Any) -> dict[str, Any]:
    """Return a PII-free, allowlisted snapshot of a malformed raw record.

    Args:
        raw_record: Arbitrary parsed JSON element from an inbound batch/page.

    Returns:
        Dictionary containing only allowlisted non-PII domain keys plus a
        ``_stripped_fields`` list of dropped key names (never their values).
        Non-mapping items return ``{"_raw_type": <type name>}``.
    """
    if not isinstance(raw_record, dict):
        return {"_raw_type": type(raw_record).__name__}

    sanitized: dict[str, Any] = {}
    stripped_fields: list[str] = []

    for raw_key, raw_value in raw_record.items():
        key = str(raw_key)
        if key in ALLOWED_SUBSCRIBER_FIELDS:
            sanitized[key] = _sanitize_allowlisted_value(raw_value)
        else:
            stripped_fields.append(key)

    if stripped_fields:
        sanitized["_stripped_fields"] = sorted(stripped_fields)

    return sanitized


def _extract_safe_account_id(raw_record: Any) -> str | None:
    """Safely extract a bounded string account_id if present on a raw dict."""
    if not isinstance(raw_record, dict):
        return None
    raw_id = raw_record.get("account_id")
    if isinstance(raw_id, str):
        stripped = raw_id.strip()
        if stripped:
            return stripped[:_MAX_ACCOUNT_ID_LENGTH]
    return None


def _build_validation_details(
    exc: ValidationError,
) -> tuple[ValidationErrorDetail, ...]:
    """Extract PII-safe Pydantic error details without raw input values."""
    details: list[ValidationErrorDetail] = []
    for err in exc.errors(include_input=False, include_url=False):
        loc = tuple(
            part if isinstance(part, str | int) else str(part)
            for part in err.get("loc", ())
        )
        details.append(
            ValidationErrorDetail(
                loc=loc,
                type=str(err.get("type", "validation_error")),
                msg=str(err.get("msg", "Invalid value")),
            )
        )
    return tuple(details)


def _summarize_validation_errors(
    details: Sequence[ValidationErrorDetail],
) -> str:
    """Format a concise one-line summary of validation error locations/messages."""
    parts: list[str] = []
    for detail in details:
        location = ".".join(str(part) for part in detail.loc) or "record"
        parts.append(f"{location}: {detail.msg}")
    return "; ".join(parts)


def partition_subscriber_records(
    raw_records: Sequence[Any],
    *,
    source: IngestionSource,
    request_id: str | None = None,
    page_number: int | None = None,
) -> ValidationBatchResult:
    """Validate raw subscriber items individually and quarantine malformed ones.

    Args:
        raw_records: Raw JSON items from an upstream API page, local file, or
            inline batch request.
        source: Origin of the batch (``inline_batch``, ``local_json``, or
            ``upstream_api``).
        request_id: Optional correlation ID linking DLQ rows to HTTP logs.
        page_number: Optional 1-indexed page number for paginated sources.

    Returns:
        ``ValidationBatchResult`` separating valid ``SubscriberRecord`` items
        from PII-scrubbed ``DeadLetterRecord`` items.
    """
    valid_records: list[SubscriberRecord] = []
    dead_letters: list[DeadLetterRecord] = []

    for index, raw_item in enumerate(raw_records):
        try:
            valid_records.append(SubscriberRecord.model_validate(raw_item))
        except ValidationError as exc:
            details = _build_validation_details(exc)
            summary = _summarize_validation_errors(details)
            account_id = _extract_safe_account_id(raw_item)
            dead_letter = DeadLetterRecord(
                source=source,
                request_id=request_id,
                account_id=account_id,
                page_number=page_number,
                record_index=index,
                error_summary=summary,
                validation_errors=details,
                sanitized_payload=sanitize_dead_letter_payload(raw_item),
                occurred_at=datetime.now(UTC),
            )
            dead_letters.append(dead_letter)
            logger.warning(
                "Quarantined malformed subscriber record to dead-letter queue "
                "(source=%s, page=%s, index=%d, account_id=%s, error_count=%d)",
                source,
                page_number,
                index,
                account_id or "unknown",
                len(details),
            )

    return ValidationBatchResult(
        valid_records=tuple(valid_records),
        dead_letters=tuple(dead_letters),
    )


def append_dead_letters_jsonl(
    dead_letters: Sequence[DeadLetterRecord],
    output_path: Path,
) -> int:
    """Append PII-scrubbed dead-letter records as JSON Lines to disk.

    Args:
        dead_letters: Quarantined dead-letter records to persist.
        output_path: Destination ``.jsonl`` file path.

    Returns:
        Number of dead-letter lines appended.
    """
    if not dead_letters:
        return 0

    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("a", encoding="utf-8") as handle:
        for record in dead_letters:
            handle.write(record.model_dump_json())
            handle.write("\n")

    logger.warning(
        "Appended %d dead-letter record(s) to %s",
        len(dead_letters),
        output_path,
    )
    return len(dead_letters)


class InMemoryDeadLetterStore:
    """Bounded in-memory DLQ backing stateless mode when Postgres is unset."""

    def __init__(self, *, max_records: int = 1000) -> None:
        self._records: deque[DeadLetterRecordResponse] = deque(maxlen=max_records)
        self._next_id: int = 1

    def save_records(
        self,
        dead_letters: Sequence[DeadLetterRecord],
        *,
        run_id: int | None = None,
    ) -> tuple[int, ...]:
        """Store dead-letter records in memory and return assigned IDs."""
        assigned_ids: list[int] = []
        for record in dead_letters:
            dlq_id = self._next_id
            self._next_id += 1
            self._records.append(
                DeadLetterRecordResponse(
                    dlq_id=dlq_id,
                    run_id=run_id,
                    source=record.source,
                    request_id=record.request_id,
                    account_id=record.account_id,
                    page_number=record.page_number,
                    record_index=record.record_index,
                    error_summary=record.error_summary,
                    validation_errors=record.validation_errors,
                    sanitized_payload=record.sanitized_payload,
                    status="pending",
                    occurred_at=record.occurred_at,
                    resolved_at=None,
                )
            )
            assigned_ids.append(dlq_id)
        return tuple(assigned_ids)

    def list_records(
        self,
        *,
        page: int,
        page_size: int,
        status: DeadLetterStatus | None = None,
        source: IngestionSource | None = None,
    ) -> PaginatedDeadLettersResponse:
        """Return newest-first paginated dead-letter records with optional filters."""
        filtered = [
            rec
            for rec in reversed(self._records)
            if (status is None or rec.status == status)
            and (source is None or rec.source == source)
        ]
        total_items = len(filtered)
        total_pages = math.ceil(total_items / page_size) if total_items > 0 else 0
        start = (page - 1) * page_size
        end = start + page_size
        return PaginatedDeadLettersResponse(
            page=page,
            page_size=page_size,
            total_items=total_items,
            total_pages=total_pages,
            has_next=page < total_pages,
            items=tuple(filtered[start:end]),
        )

    def update_status(
        self,
        dlq_id: int,
        new_status: DeadLetterStatus,
    ) -> DeadLetterRecordResponse | None:
        """Update the triage status of an in-memory dead-letter record."""
        resolved_at = None if new_status == "pending" else datetime.now(UTC)
        for idx, existing in enumerate(self._records):
            if existing.dlq_id == dlq_id:
                updated = existing.model_copy(
                    update={"status": new_status, "resolved_at": resolved_at}
                )
                self._records[idx] = updated
                return updated
        return None
