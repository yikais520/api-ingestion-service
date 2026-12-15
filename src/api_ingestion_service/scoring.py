"""Pure churn-risk scoring and summary aggregation logic."""

import logging
from collections.abc import Sequence
from datetime import UTC, datetime

from api_ingestion_service.config import PipelineConfig
from api_ingestion_service.models import (
    ChurnSummary,
    RiskTier,
    ScoredAccount,
    SubscriberRecord,
)

logger = logging.getLogger(__name__)


def classify_risk_tier(score: int, config: PipelineConfig) -> RiskTier:
    """Map a numeric churn risk score to its categorical risk tier.

    Args:
        score: Bounded churn risk score.
        config: Pipeline configuration containing tier thresholds.

    Returns:
        "HIGH", "MEDIUM", or "LOW" based on configured thresholds.
    """
    if score >= config.high_risk_threshold:
        return "HIGH"
    if score >= config.medium_risk_threshold:
        return "MEDIUM"
    return "LOW"


def score_subscriber(
    subscriber: SubscriberRecord,
    config: PipelineConfig,
) -> ScoredAccount:
    """Calculate churn risk score and annual revenue at risk for one subscriber.

    Args:
        subscriber: Normalized, PII-free subscriber record.
        config: Pipeline configuration containing scoring bounds and thresholds.

    Returns:
        An immutable ScoredAccount with the computed score, tier, and revenue risk.
    """
    had_parse_error = subscriber.monthly_arpu is None
    if subscriber.monthly_arpu is None:
        logger.warning(
            "Missing or invalid monthly_arpu for account_id=%s; defaulting to 0.0",
            subscriber.account_id,
        )
        arpu = 0.0
    else:
        arpu = subscriber.monthly_arpu

    score = 0
    if subscriber.tenure_months < 6:
        score += 30
    elif subscriber.tenure_months < 12:
        score += 15

    if subscriber.support_tickets_30d >= 4:
        score += 35
    elif subscriber.support_tickets_30d >= 2:
        score += 15

    if subscriber.dropped_call_rate > 0.05:
        score += 20

    if not subscriber.autopay_enabled:
        score += 10

    if subscriber.promo_expiring_days <= 14:
        score += 15

    bounded_score = min(score, config.max_risk_score)
    tier = classify_risk_tier(bounded_score, config)
    annual_rev_at_risk = round(arpu * 12 * (bounded_score / 100.0), 2)

    logger.debug(
        "Scored account_id=%s risk_score=%d risk_tier=%s",
        subscriber.account_id,
        bounded_score,
        tier,
    )

    return ScoredAccount(
        account_id=subscriber.account_id,
        plan_tier=subscriber.plan_tier,
        risk_score=bounded_score,
        risk_tier=tier,
        annual_rev_at_risk=annual_rev_at_risk,
        had_parse_error=had_parse_error,
    )


def build_churn_summary(
    subscribers: Sequence[SubscriberRecord],
    config: PipelineConfig,
    *,
    dead_letter_count: int = 0,
) -> ChurnSummary:
    """Evaluate a batch of subscribers and build an aggregated churn summary.

    Args:
        subscribers: Sequence of normalized subscriber records to score.
        config: Pipeline configuration containing scoring thresholds.
        dead_letter_count: Count of malformed records quarantined to the DLQ.

    Returns:
        An immutable ChurnSummary with flagged accounts sorted by descending risk.
    """
    scored = [score_subscriber(sub, config) for sub in subscribers]
    parse_errors = sum(1 for account in scored if account.had_parse_error)

    flagged = sorted(
        (account for account in scored if account.risk_tier in ("HIGH", "MEDIUM")),
        key=lambda account: account.risk_score,
        reverse=True,
    )
    total_rev_at_risk = round(
        sum(account.annual_rev_at_risk for account in flagged),
        2,
    )

    return ChurnSummary(
        generated_at=datetime.now(UTC).isoformat(),
        total_processed=len(subscribers),
        flagged_count=len(flagged),
        parse_errors=parse_errors,
        dead_letter_count=dead_letter_count,
        total_annual_rev_at_risk=total_rev_at_risk,
        flagged_accounts=tuple(flagged),
    )
