"""Unit tests for PII-safe dead-letter error handling and storage."""

import json
from pathlib import Path
from typing import Any

from api_ingestion_service.dead_letter import (
    InMemoryDeadLetterStore,
    append_dead_letters_jsonl,
    partition_subscriber_records,
    sanitize_dead_letter_payload,
)


def test_sanitize_dead_letter_payload_enforces_allowlist_and_strips_pii() -> None:
    """Only allowlisted domain keys survive; unknown PII fields are stripped."""
    raw = {
        "account_id": "ACC-BAD-1",
        "plan_tier": "Magenta Max",
        "tenure_months": -5,
        "customer_name": "Jordan Patel",
        "email": "j.patel@example.com",
        "phone": "206-555-0142",
        "ssn": "123-45-6789",
        "home_address": "123 Secret St",
        "monthly_arpu": {"nested": "should-redact"},
    }

    sanitized = sanitize_dead_letter_payload(raw)
    serialized = json.dumps(sanitized)

    assert sanitized["account_id"] == "ACC-BAD-1"
    assert sanitized["plan_tier"] == "Magenta Max"
    assert sanitized["tenure_months"] == -5
    assert sanitized["monthly_arpu"] == "<redacted:dict>"
    assert sanitized["_stripped_fields"] == [
        "customer_name",
        "email",
        "home_address",
        "phone",
        "ssn",
    ]
    for secret in ("Jordan Patel", "j.patel@example.com", "123-45-6789", "123 Secret"):
        assert secret not in serialized


def test_sanitize_dead_letter_payload_handles_non_dict_and_long_strings() -> None:
    """Non-dict items never leak raw strings; oversized allowlisted strings truncate."""
    assert sanitize_dead_letter_payload("raw-pii@example.com") == {"_raw_type": "str"}
    assert sanitize_dead_letter_payload(12345) == {"_raw_type": "int"}

    oversized = {"account_id": "A" * 400}
    sanitized = sanitize_dead_letter_payload(oversized)
    assert sanitized["account_id"].endswith("...[truncated]")
    assert len(sanitized["account_id"]) < 300


def test_partition_subscriber_records_quarantines_malformed_without_leaking_pii(
    sample_raw_subscriber_with_pii: dict[str, Any],
) -> None:
    """Mixed batches score valid records and quarantine malformed rows safely."""
    bad_record = {
        **sample_raw_subscriber_with_pii,
        "account_id": "ACC-MALFORMED",
        "tenure_months": -3,
        "dropped_call_rate": 1.75,
        "ssn": "999-00-1111",
    }
    raw_batch: list[Any] = [
        sample_raw_subscriber_with_pii,
        bad_record,
        "totally-corrupt-item-secret@example.com",
    ]

    result = partition_subscriber_records(
        raw_batch,
        source="upstream_api",
        request_id="req-dlq-123",
        page_number=2,
    )

    assert len(result.valid_records) == 1
    assert result.valid_records[0].account_id == "ACC-10042"
    assert len(result.dead_letters) == 2

    first_dlq, second_dlq = result.dead_letters
    assert first_dlq.source == "upstream_api"
    assert first_dlq.request_id == "req-dlq-123"
    assert first_dlq.page_number == 2
    assert first_dlq.record_index == 1
    assert first_dlq.account_id == "ACC-MALFORMED"
    assert len(first_dlq.validation_errors) == 2
    assert "tenure_months" in first_dlq.error_summary
    assert "dropped_call_rate" in first_dlq.error_summary

    assert second_dlq.record_index == 2
    assert second_dlq.account_id is None
    assert second_dlq.sanitized_payload == {"_raw_type": "str"}

    # Zero PII values anywhere in serialized DLQ entries
    dumped = first_dlq.model_dump_json() + second_dlq.model_dump_json()
    for pii in (
        "Jordan Patel",
        "j.patel@example.com",
        "206-555-0142",
        "999-00-1111",
        "secret@example.com",
    ):
        assert pii not in dumped


def test_append_dead_letters_jsonl_writes_parseable_lines(
    tmp_path: Path,
    sample_raw_subscriber_with_pii: dict[str, Any],
) -> None:
    """append_dead_letters_jsonl appends valid JSONL without PII values."""
    bad = {**sample_raw_subscriber_with_pii, "dropped_call_rate": 2.5}
    result = partition_subscriber_records([bad], source="local_json")
    dlq_file = tmp_path / "dlq" / "dead_letters.jsonl"

    written = append_dead_letters_jsonl(result.dead_letters, dlq_file)
    assert written == 1
    assert append_dead_letters_jsonl((), dlq_file) == 0

    lines = dlq_file.read_text(encoding="utf-8").splitlines()
    assert len(lines) == 1
    parsed = json.loads(lines[0])
    assert parsed["account_id"] == "ACC-10042"
    assert parsed["source"] == "local_json"
    assert "j.patel@example.com" not in lines[0]


def test_in_memory_dead_letter_store_pagination_filters_and_status_updates(
    sample_raw_subscriber_with_pii: dict[str, Any],
) -> None:
    """InMemoryDeadLetterStore paginates newest-first and updates triage statuses."""
    store = InMemoryDeadLetterStore(max_records=10)
    bad_1 = {
        **sample_raw_subscriber_with_pii,
        "account_id": "ACC-1",
        "tenure_months": -1,
    }
    bad_2 = {
        **sample_raw_subscriber_with_pii,
        "account_id": "ACC-2",
        "tenure_months": -2,
    }
    b1 = partition_subscriber_records([bad_1], source="local_json")
    b2 = partition_subscriber_records([bad_2], source="inline_batch")

    ids_1 = store.save_records(b1.dead_letters)
    ids_2 = store.save_records(b2.dead_letters)
    assert ids_1 == (1,)
    assert ids_2 == (2,)

    page = store.list_records(page=1, page_size=1)
    assert page.total_items == 2
    assert page.total_pages == 2
    assert page.has_next is True
    assert page.items[0].account_id == "ACC-2"

    local_only = store.list_records(page=1, page_size=10, source="local_json")
    assert [item.account_id for item in local_only.items] == ["ACC-1"]

    replayed = store.update_status(1, "replayed")
    assert replayed is not None
    assert replayed.status == "replayed"
    assert replayed.resolved_at is not None

    reopened = store.update_status(1, "pending")
    assert reopened is not None
    assert reopened.status == "pending"
    assert reopened.resolved_at is None

    assert store.update_status(999, "discarded") is None
