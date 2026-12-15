"""Unit tests for local JSON payload loading and summary persistence."""

import json
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from api_ingestion_service.config import PipelineConfig
from api_ingestion_service.loader import (
    load_subscribers,
    load_subscribers_with_dlq,
    save_churn_summary,
)
from api_ingestion_service.scoring import build_churn_summary


def test_load_subscribers_reads_and_strips_pii(
    tmp_path: Path,
    sample_raw_subscriber_with_pii: dict[str, Any],
) -> None:
    """load_subscribers validates the page envelope and strips subscriber PII."""
    payload = {
        "page": 1,
        "total_pages": 1,
        "fetched_at": "2026-12-03T18:00:00Z",
        "subscribers": [sample_raw_subscriber_with_pii],
    }
    input_file = tmp_path / "payload.json"
    input_file.write_text(json.dumps(payload), encoding="utf-8")

    records = load_subscribers(input_file)

    assert len(records) == 1
    assert records[0].account_id == "ACC-10042"
    assert "email" not in records[0].model_dump()


def test_load_subscribers_missing_file_raises(tmp_path: Path) -> None:
    """Missing input file raises FileNotFoundError."""
    with pytest.raises(FileNotFoundError):
        load_subscribers(tmp_path / "does_not_exist.json")


def test_load_subscribers_invalid_schema_raises(tmp_path: Path) -> None:
    """Malformed payload raises Pydantic ValidationError."""
    bad_file = tmp_path / "bad.json"
    bad_file.write_text('{"page": 0, "subscribers": []}', encoding="utf-8")

    with pytest.raises(ValidationError):
        load_subscribers(bad_file)


def test_save_churn_summary_creates_parent_dirs_and_writes_json(
    tmp_path: Path,
    default_config: PipelineConfig,
    sample_raw_subscriber_with_pii: dict[str, Any],
) -> None:
    """save_churn_summary creates missing directories and omits internal fields."""
    payload = {
        "page": 1,
        "total_pages": 1,
        "fetched_at": "2026-12-03T18:00:00Z",
        "subscribers": [{**sample_raw_subscriber_with_pii, "monthly_arpu": None}],
    }
    input_file = tmp_path / "in.json"
    input_file.write_text(json.dumps(payload), encoding="utf-8")

    records = load_subscribers(input_file)
    summary = build_churn_summary(records, default_config)

    output_file = tmp_path / "nested" / "reports" / "summary.json"
    save_churn_summary(summary, output_file)

    assert output_file.exists()
    parsed = json.loads(output_file.read_text(encoding="utf-8"))
    assert parsed["total_processed"] == 1
    assert parsed["parse_errors"] == 1
    assert "had_parse_error" not in parsed["flagged_accounts"][0]


def test_load_subscribers_with_dlq_partitions_malformed_rows(
    tmp_path: Path,
    sample_raw_subscriber_with_pii: dict[str, Any],
) -> None:
    """One malformed subscriber row is quarantined while valid rows succeed."""
    payload = {
        "page": 1,
        "total_pages": 1,
        "fetched_at": "2026-12-03T18:00:00Z",
        "subscribers": [
            sample_raw_subscriber_with_pii,
            {
                **sample_raw_subscriber_with_pii,
                "account_id": "ACC-CORRUPT",
                "dropped_call_rate": 5.0,
            },
        ],
    }
    input_file = tmp_path / "mixed.json"
    input_file.write_text(json.dumps(payload), encoding="utf-8")

    batch = load_subscribers_with_dlq(input_file, request_id="trace-file-1")

    assert len(batch.valid_records) == 1
    assert batch.valid_records[0].account_id == "ACC-10042"
    assert len(batch.dead_letters) == 1
    assert batch.dead_letters[0].account_id == "ACC-CORRUPT"
    assert batch.dead_letters[0].request_id == "trace-file-1"
    assert "j.patel@example.com" not in batch.dead_letters[0].model_dump_json()
