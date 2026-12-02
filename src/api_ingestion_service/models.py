"""Pydantic v2 data contracts for subscriber ingestion and churn reporting.

Note:
    Customer PII fields (such as customer_name, email, and phone) are
    intentionally excluded from these models. Setting ``extra="ignore"`` on
    inbound models strips PII automatically at the ingestion boundary so
    downstream scoring, logging, and reporting cannot leak personal data.
"""

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

type RiskTier = Literal["HIGH", "MEDIUM", "LOW"]
type FlaggedRiskTier = Literal["HIGH", "MEDIUM"]


class SubscriberRecord(BaseModel):
    """Normalized, PII-free contract for a single subscriber record."""

    model_config = ConfigDict(frozen=True, extra="ignore")

    account_id: str = Field(min_length=1)
    plan_tier: str = Field(min_length=1)
    monthly_arpu: float | None = None
    tenure_months: int = Field(ge=0)
    support_tickets_30d: int = Field(ge=0)
    dropped_call_rate: float = Field(ge=0.0, le=1.0)
    autopay_enabled: bool
    promo_expiring_days: int = Field(ge=0)

    @field_validator("monthly_arpu", mode="before")
    @classmethod
    def coerce_optional_arpu(cls, value: object) -> float | None:
        """Coerce numeric strings to float; map missing/invalid values to None."""
        if value is None or isinstance(value, bool):
            return None
        if isinstance(value, int | float | str):
            try:
                parsed = float(value)
            except ValueError:
                return None
            return parsed if parsed >= 0.0 else None
        return None


class SubscriberPageResponse(BaseModel):
    """Validated envelope for one paginated subscriber API response."""

    model_config = ConfigDict(frozen=True, extra="ignore")

    page: int = Field(ge=1)
    total_pages: int = Field(ge=1)
    fetched_at: datetime
    subscribers: tuple[SubscriberRecord, ...]


class ScoredAccount(BaseModel):
    """Result of evaluating churn risk for a single subscriber."""

    model_config = ConfigDict(frozen=True)

    account_id: str
    plan_tier: str
    risk_score: int = Field(ge=0)
    risk_tier: RiskTier
    annual_rev_at_risk: float = Field(ge=0.0)
    had_parse_error: bool = Field(default=False, exclude=True)


class ChurnSummary(BaseModel):
    """Aggregated churn risk report across a batch of subscribers."""

    model_config = ConfigDict(frozen=True)

    generated_at: str
    total_processed: int = Field(ge=0)
    flagged_count: int = Field(ge=0)
    parse_errors: int = Field(ge=0)
    total_annual_rev_at_risk: float = Field(ge=0.0)
    flagged_accounts: tuple[ScoredAccount, ...]


class HealthResponse(BaseModel):
    """Liveness check payload for GET /healthz."""

    model_config = ConfigDict(frozen=True)

    status: Literal["ok"] = "ok"
    service: str = "api-ingestion-service"
    upstream_configured: bool


class ChurnScoreRequest(BaseModel):
    """Strict inbound request body for POST /v1/churn/score.

    Uses ``extra="forbid"`` at the request envelope level so caller typos fail
    fast with HTTP 422, while nested ``SubscriberRecord`` models still strip
    upstream PII via ``extra="ignore"``.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    subscribers: tuple[SubscriberRecord, ...] = Field(min_length=1)


class IngestRequest(BaseModel):
    """Optional request body for POST /v1/churn/ingest."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    persist_report: bool = False


class PaginatedFlaggedAccountsResponse(BaseModel):
    """Paginated response envelope for GET /v1/churn/flagged."""

    model_config = ConfigDict(frozen=True)

    generated_at: str | None = None
    page: int = Field(ge=1)
    page_size: int = Field(ge=1, le=100)
    total_items: int = Field(ge=0)
    total_pages: int = Field(ge=0)
    has_next: bool
    items: tuple[ScoredAccount, ...]
