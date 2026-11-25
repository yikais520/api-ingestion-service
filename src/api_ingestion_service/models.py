"""Typed domain models for subscriber ingestion and churn risk reporting.

Note:
    Customer PII fields (such as customer_name, email, and phone) are
    intentionally excluded from these internal models so downstream scoring,
    logging, and reporting cannot accidentally leak personal data.
"""

from dataclasses import dataclass
from typing import Literal

type RiskTier = Literal["HIGH", "MEDIUM", "LOW"]


@dataclass(frozen=True)
class SubscriberRecord:
    """Normalized, PII-free representation of a subscriber record.

    Attributes:
        account_id: Opaque subscriber account identifier.
        plan_tier: Name of the subscriber's current mobile plan.
        monthly_arpu: Parsed monthly average revenue per user, or None if invalid.
        tenure_months: Number of months the subscriber has been active.
        support_tickets_30d: Support ticket count over the last 30 days.
        dropped_call_rate: Fraction of dropped calls (0.0 to 1.0).
        autopay_enabled: Whether autopay is active on the account.
        promo_expiring_days: Days remaining until promotional pricing expires.
    """

    account_id: str
    plan_tier: str
    monthly_arpu: float | None
    tenure_months: int
    support_tickets_30d: int
    dropped_call_rate: float
    autopay_enabled: bool
    promo_expiring_days: int


@dataclass(frozen=True)
class ScoredAccount:
    """Result of evaluating churn risk for a single subscriber.

    Attributes:
        account_id: Opaque subscriber account identifier.
        plan_tier: Name of the subscriber's current mobile plan.
        risk_score: Bounded churn risk score (0 to config.max_risk_score).
        risk_tier: Categorical risk tier ("HIGH", "MEDIUM", or "LOW").
        annual_rev_at_risk: Estimated annual revenue exposed to churn.
        had_parse_error: True if monthly_arpu was missing or unparseable.
    """

    account_id: str
    plan_tier: str
    risk_score: int
    risk_tier: RiskTier
    annual_rev_at_risk: float
    had_parse_error: bool = False

    def to_report_dict(self) -> dict[str, object]:
        """Serialize the scored account into the JSON report schema."""
        return {
            "account_id": self.account_id,
            "plan_tier": self.plan_tier,
            "risk_score": self.risk_score,
            "risk_tier": self.risk_tier,
            "annual_rev_at_risk": self.annual_rev_at_risk,
        }


@dataclass(frozen=True)
class ChurnSummary:
    """Aggregated churn risk report across a batch of subscribers.

    Attributes:
        generated_at: UTC ISO-8601 timestamp when the summary was produced.
        total_processed: Total number of subscriber records evaluated.
        flagged_count: Number of HIGH and MEDIUM risk accounts flagged.
        parse_errors: Count of records with missing or invalid monthly_arpu.
        total_annual_rev_at_risk: Sum of annual revenue at risk for flagged accounts.
        flagged_accounts: Flagged accounts sorted from highest to lowest risk score.
    """

    generated_at: str
    total_processed: int
    flagged_count: int
    parse_errors: int
    total_annual_rev_at_risk: float
    flagged_accounts: tuple[ScoredAccount, ...]

    def to_dict(self) -> dict[str, object]:
        """Serialize the full churn summary into a JSON-compatible dictionary."""
        return {
            "generated_at": self.generated_at,
            "total_processed": self.total_processed,
            "flagged_count": self.flagged_count,
            "parse_errors": self.parse_errors,
            "total_annual_rev_at_risk": self.total_annual_rev_at_risk,
            "flagged_accounts": [
                account.to_report_dict() for account in self.flagged_accounts
            ],
        }
