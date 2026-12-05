"""Unit tests for Pydantic v2 data contracts and PII stripping."""

from typing import Any

import pytest
from pydantic import ValidationError

from api_ingestion_service.models import (
    ChurnScoreRequest,
    IngestRequest,
    KnowledgeDocumentInput,
    KnowledgeSearchRequest,
    ScoredAccount,
    SubscriberRecord,
)


def test_subscriber_record_strips_pii_at_boundary(
    sample_raw_subscriber_with_pii: dict[str, Any],
) -> None:
    """Upstream PII fields must be silently dropped via extra='ignore'."""
    record = SubscriberRecord.model_validate(sample_raw_subscriber_with_pii)

    dumped = record.model_dump()
    serialized = record.model_dump_json()

    assert record.account_id == "ACC-10042"
    for pii_field in ("customer_name", "email", "phone"):
        assert pii_field not in dumped
        assert not hasattr(record, pii_field)
    for pii_value in ("Jordan Patel", "j.patel@example.com", "206-555-0142"):
        assert pii_value not in serialized


@pytest.mark.parametrize(
    ("raw_arpu", "expected"),
    [
        (85.5, 85.5),
        (60, 60.0),
        (0, 0.0),
        ("60.00", 60.0),
        (" 42.25 ", 42.25),
        (None, None),
        ("", None),
        ("N/A", None),
        (-15.0, None),
        ("-5.50", None),
        (True, None),
        (False, None),
        ({"amount": 50}, None),
    ],
)
def test_monthly_arpu_coercion(
    sample_raw_subscriber_with_pii: dict[str, Any],
    raw_arpu: object,
    expected: float | None,
) -> None:
    """Dirty monthly_arpu values coerce cleanly or fall back to None."""
    payload = {**sample_raw_subscriber_with_pii, "monthly_arpu": raw_arpu}
    record = SubscriberRecord.model_validate(payload)
    assert record.monthly_arpu == expected


@pytest.mark.parametrize(
    ("field_name", "bad_value"),
    [
        ("account_id", ""),
        ("plan_tier", ""),
        ("tenure_months", -1),
        ("support_tickets_30d", -1),
        ("dropped_call_rate", -0.01),
        ("dropped_call_rate", 1.01),
        ("promo_expiring_days", -5),
    ],
)
def test_subscriber_record_rejects_out_of_bounds_fields(
    sample_raw_subscriber_with_pii: dict[str, Any],
    field_name: str,
    bad_value: object,
) -> None:
    """Field constraints reject invalid identifiers, negative counts, and bad rates."""
    payload = {**sample_raw_subscriber_with_pii, field_name: bad_value}
    with pytest.raises(ValidationError):
        SubscriberRecord.model_validate(payload)


def test_subscriber_record_is_frozen(
    sample_raw_subscriber_with_pii: dict[str, Any],
) -> None:
    """Models use frozen=True so records cannot be mutated after validation."""
    record = SubscriberRecord.model_validate(sample_raw_subscriber_with_pii)
    with pytest.raises(ValidationError):
        record.plan_tier = "Other Plan"  # type: ignore[misc]


def test_churn_score_request_forbids_unknown_envelope_keys_but_strips_nested_pii(
    sample_raw_subscriber_with_pii: dict[str, Any],
) -> None:
    """Envelope rejects caller typos (extra='forbid') while items still strip PII."""
    valid_req = ChurnScoreRequest.model_validate(
        {"subscribers": [sample_raw_subscriber_with_pii]}
    )
    assert len(valid_req.subscribers) == 1
    assert "email" not in valid_req.subscribers[0].model_dump()

    with pytest.raises(ValidationError):
        ChurnScoreRequest.model_validate(
            {
                "subscribers": [sample_raw_subscriber_with_pii],
                "unexpected_flag": True,
            }
        )

    with pytest.raises(ValidationError):
        ChurnScoreRequest.model_validate({"subscribers": []})


def test_ingest_request_forbids_unknown_fields() -> None:
    """IngestRequest defaults persist_report=False and rejects typo keys."""
    assert IngestRequest().persist_report is False
    with pytest.raises(ValidationError):
        IngestRequest.model_validate({"persist_reports": True})


def test_scored_account_excludes_internal_parse_error_flag_from_serialization() -> None:
    """had_parse_error is tracked internally but excluded from API JSON output."""
    account = ScoredAccount(
        account_id="ACC-1",
        plan_tier="Essentials",
        risk_score=50,
        risk_tier="MEDIUM",
        annual_rev_at_risk=0.0,
        had_parse_error=True,
    )
    assert account.had_parse_error is True
    assert "had_parse_error" not in account.model_dump()
    assert "had_parse_error" not in account.model_dump_json()


def test_knowledge_contracts_validate_weights_roles_and_forbid_typos() -> None:
    """Knowledge models enforce strict fields and positive hybrid weight sum."""
    doc = KnowledgeDocumentInput(
        doc_id="DOC-SAVE-1",
        title="Magenta Max Save Offer",
        content="Offer $15/mo loyalty credit for 12 months.",
        doc_type="promo_offer",
        plan_tier="Magenta Max",
        risk_tier="HIGH",
    )
    assert doc.allowed_roles == ("analyst", "retention_agent", "manager")

    with pytest.raises(ValidationError):
        KnowledgeDocumentInput.model_validate(
            {
                "doc_id": "DOC-1",
                "title": "Typo",
                "content": "Body",
                "doc_type": "playbook",
                "unknown_key": 123,
            }
        )

    req = KnowledgeSearchRequest(query="dropped call save credit")
    assert req.caller_role == "analyst"
    assert req.rrf_k == 60

    with pytest.raises(ValidationError, match="vector_weight or fts_weight"):
        KnowledgeSearchRequest(
            query="dropped calls",
            vector_weight=0.0,
            fts_weight=0.0,
        )
