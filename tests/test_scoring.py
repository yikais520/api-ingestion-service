"""Unit tests for churn risk scoring and summary aggregation."""

import logging
from collections.abc import Callable

import pytest

from api_ingestion_service.config import PipelineConfig
from api_ingestion_service.models import RiskTier, SubscriberRecord
from api_ingestion_service.scoring import (
    build_churn_summary,
    classify_risk_tier,
    score_subscriber,
)


@pytest.mark.parametrize(
    ("score", "expected_tier"),
    [
        (0, "LOW"),
        (39, "LOW"),
        (40, "MEDIUM"),
        (69, "MEDIUM"),
        (70, "HIGH"),
        (100, "HIGH"),
    ],
)
def test_classify_risk_tier_boundaries(
    default_config: PipelineConfig,
    score: int,
    expected_tier: RiskTier,
) -> None:
    """Exact threshold edges classify cleanly into LOW, MEDIUM, and HIGH."""
    assert classify_risk_tier(score, default_config) == expected_tier


def test_score_subscriber_low_risk(
    default_config: PipelineConfig,
    make_subscriber: Callable[..., SubscriberRecord],
) -> None:
    """Healthy long-tenure subscriber scores 0 with zero revenue at risk."""
    sub = make_subscriber()
    result = score_subscriber(sub, default_config)

    assert result.risk_score == 0
    assert result.risk_tier == "LOW"
    assert result.annual_rev_at_risk == 0.0
    assert result.had_parse_error is False


def test_score_subscriber_medium_risk_factor_sum(
    default_config: PipelineConfig,
    make_subscriber: Callable[..., SubscriberRecord],
) -> None:
    """Medium-tenure (+15), 2 tickets (+15), promo expiring (+15) -> score 45."""
    sub = make_subscriber(
        monthly_arpu=100.0,
        tenure_months=8,
        support_tickets_30d=2,
        promo_expiring_days=14,
    )
    result = score_subscriber(sub, default_config)

    assert result.risk_score == 45
    assert result.risk_tier == "MEDIUM"
    assert result.annual_rev_at_risk == 540.0


def test_score_subscriber_caps_at_max_risk_score(
    default_config: PipelineConfig,
    make_subscriber: Callable[..., SubscriberRecord],
) -> None:
    """Raw factor sum of 110 caps at max_risk_score (100) for score and revenue."""
    sub = make_subscriber(
        monthly_arpu=80.0,
        tenure_months=2,  # +30
        support_tickets_30d=5,  # +35
        dropped_call_rate=0.10,  # +20
        autopay_enabled=False,  # +10
        promo_expiring_days=3,  # +15 -> raw 110, capped at 100
    )
    result = score_subscriber(sub, default_config)

    assert result.risk_score == 100
    assert result.risk_tier == "HIGH"
    assert result.annual_rev_at_risk == 960.0


def test_score_subscriber_missing_arpu_logs_warning_and_flags_parse_error(
    default_config: PipelineConfig,
    make_subscriber: Callable[..., SubscriberRecord],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Missing monthly_arpu defaults to 0.0 revenue, sets had_parse_error, and logs."""
    sub = make_subscriber(account_id="ACC-NULL", monthly_arpu=None)

    with caplog.at_level(logging.WARNING):
        result = score_subscriber(sub, default_config)

    assert result.had_parse_error is True
    assert result.annual_rev_at_risk == 0.0
    assert "ACC-NULL" in caplog.text


def test_build_churn_summary_filters_sorts_and_aggregates(
    default_config: PipelineConfig,
    make_subscriber: Callable[..., SubscriberRecord],
) -> None:
    """Summary keeps HIGH/MEDIUM sorted descending and counts all parse errors."""
    low_with_null_arpu = make_subscriber(account_id="ACC-LOW", monthly_arpu=None)
    medium_sub = make_subscriber(
        account_id="ACC-MED",
        monthly_arpu=50.0,
        tenure_months=8,  # +15
        support_tickets_30d=2,  # +15
        promo_expiring_days=10,  # +15 -> 45 (MEDIUM, rev=270.0)
    )
    high_sub = make_subscriber(
        account_id="ACC-HIGH",
        monthly_arpu=100.0,
        tenure_months=3,  # +30
        support_tickets_30d=4,  # +35
        autopay_enabled=False,  # +10 -> 75 (HIGH, rev=900.0)
    )

    summary = build_churn_summary(
        [low_with_null_arpu, medium_sub, high_sub],
        default_config,
    )

    assert summary.total_processed == 3
    assert summary.flagged_count == 2
    assert summary.parse_errors == 1
    assert [a.account_id for a in summary.flagged_accounts] == ["ACC-HIGH", "ACC-MED"]
    assert summary.total_annual_rev_at_risk == 1170.0


def test_build_churn_summary_empty_batch(default_config: PipelineConfig) -> None:
    """Empty subscriber batch produces zeroed summary safely."""
    summary = build_churn_summary([], default_config)

    assert summary.total_processed == 0
    assert summary.flagged_count == 0
    assert summary.parse_errors == 0
    assert summary.total_annual_rev_at_risk == 0.0
    assert summary.flagged_accounts == ()
