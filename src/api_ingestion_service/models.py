"""Pydantic v2 data contracts for subscriber ingestion and churn reporting.

Note:
    Customer PII fields (such as customer_name, email, and phone) are
    intentionally excluded from these models. Setting ``extra="ignore"`` on
    inbound models strips PII automatically at the ingestion boundary so
    downstream scoring, logging, and reporting cannot leak personal data.
"""

from datetime import datetime
from typing import Any, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

type RiskTier = Literal["HIGH", "MEDIUM", "LOW"]
type FlaggedRiskTier = Literal["HIGH", "MEDIUM"]
type IngestionSource = Literal["inline_batch", "local_json", "upstream_api"]
type KnowledgeDocType = Literal["playbook", "promo_offer", "incident_note", "policy"]
type AccessRole = Literal["analyst", "retention_agent", "manager", "admin"]
type DeadLetterStatus = Literal["pending", "replayed", "discarded"]
type HealthStatus = Literal["ok", "degraded"]
type ReadinessStatus = Literal["ready", "not_ready"]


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


class RawSubscriberPageEnvelope(BaseModel):
    """Envelope contract used before per-record validation and dead-lettering."""

    model_config = ConfigDict(frozen=True, extra="ignore")

    page: int = Field(ge=1)
    total_pages: int = Field(ge=1)
    fetched_at: datetime
    subscribers: tuple[Any, ...]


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
    dead_letter_count: int = Field(default=0, ge=0)
    total_annual_rev_at_risk: float = Field(ge=0.0)
    flagged_accounts: tuple[ScoredAccount, ...]


class HealthResponse(BaseModel):
    """Liveness and optional database status payload for GET /healthz."""

    model_config = ConfigDict(frozen=True)

    status: HealthStatus = "ok"
    service: str = "api-ingestion-service"
    upstream_configured: bool
    database_configured: bool = False
    database_healthy: bool | None = None


class ReadinessResponse(BaseModel):
    """Traffic-readiness and graceful-drain payload for GET /readyz."""

    model_config = ConfigDict(frozen=True)

    status: ReadinessStatus
    service: str = "api-ingestion-service"
    shutting_down: bool = False
    in_flight_requests: int = Field(default=0, ge=0)
    database_configured: bool = False
    database_healthy: bool | None = None
    reason: str | None = None


class ChurnScoreRequest(BaseModel):
    """Strict inbound request body validating every subscriber eagerly.

    Uses ``extra="forbid"`` at the request envelope level so caller typos fail
    fast with HTTP 422, while nested ``SubscriberRecord`` models still strip
    upstream PII via ``extra="ignore"``.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    subscribers: tuple[SubscriberRecord, ...] = Field(min_length=1)


class ChurnBatchScoreRequest(BaseModel):
    """Inbound request body for POST /v1/churn/score with dead-letter support.

    Uses ``extra="forbid"`` at the envelope level so caller typos fail fast
    with HTTP 422. When ``quarantine_invalid`` is ``True`` (default), malformed
    records are scrubbed of PII and routed to the dead-letter queue while valid
    records are scored normally. Set ``quarantine_invalid=False`` for strict
    all-or-nothing HTTP 422 validation.
    """

    model_config = ConfigDict(
        frozen=True,
        extra="forbid",
        json_schema_extra={
            "examples": [
                {
                    "quarantine_invalid": True,
                    "subscribers": [
                        {
                            "account_id": "ACC-10042",
                            "plan_tier": "Magenta Max",
                            "monthly_arpu": 85.5,
                            "tenure_months": 4,
                            "support_tickets_30d": 4,
                            "dropped_call_rate": 0.08,
                            "autopay_enabled": False,
                            "promo_expiring_days": 12,
                        }
                    ],
                }
            ]
        },
    )

    subscribers: tuple[Any, ...] = Field(min_length=1)
    quarantine_invalid: bool = True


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


class KnowledgeDocumentInput(BaseModel):
    """Inbound document contract for hybrid vector + full-text knowledge storage."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    doc_id: str = Field(min_length=1, max_length=128)
    title: str = Field(min_length=1, max_length=256)
    content: str = Field(min_length=1)
    doc_type: KnowledgeDocType
    plan_tier: str | None = Field(default=None, min_length=1, max_length=64)
    risk_tier: RiskTier | None = None
    allowed_roles: tuple[AccessRole, ...] = Field(
        default=("analyst", "retention_agent", "manager"),
        min_length=1,
    )
    metadata: dict[str, Any] = Field(default_factory=dict)


class KnowledgeUpsertRequest(BaseModel):
    """Batch upsert payload for POST /v1/knowledge/documents."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    documents: tuple[KnowledgeDocumentInput, ...] = Field(min_length=1, max_length=100)


class KnowledgeUpsertResponse(BaseModel):
    """Confirmation payload returned after upserting knowledge documents."""

    model_config = ConfigDict(frozen=True)

    upserted_count: int = Field(ge=0)
    doc_ids: tuple[str, ...]


class KnowledgeSearchRequest(BaseModel):
    """Hybrid search query combining RBAC, relational filters, FTS, and pgvector."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    query: str = Field(min_length=1, max_length=500)
    caller_role: AccessRole = "analyst"
    plan_tier: str | None = Field(default=None, min_length=1, max_length=64)
    risk_tier: RiskTier | None = None
    doc_type: KnowledgeDocType | None = None
    created_after: datetime | None = None
    limit: int = Field(default=5, ge=1, le=50)
    vector_weight: float = Field(default=0.5, ge=0.0, le=1.0)
    fts_weight: float = Field(default=0.5, ge=0.0, le=1.0)
    rrf_k: int = Field(default=60, ge=1, le=1000)

    @model_validator(mode="after")
    def validate_weights(self) -> Self:
        """Ensure at least one retrieval signal has non-zero weight."""
        if self.vector_weight + self.fts_weight <= 0.0:
            msg = "At least one of vector_weight or fts_weight must be positive"
            raise ValueError(msg)
        return self


class KnowledgeSearchResult(BaseModel):
    """Single hybrid search hit exposing lexical, vector, and fused RRF scores."""

    model_config = ConfigDict(frozen=True)

    doc_id: str
    title: str
    content: str
    doc_type: KnowledgeDocType
    plan_tier: str | None = None
    risk_tier: RiskTier | None = None
    allowed_roles: tuple[str, ...]
    metadata: dict[str, Any]
    created_at: datetime
    cosine_similarity: float
    fts_score: float
    vec_rank: int | None = None
    fts_rank: int | None = None
    rrf_score: float


class KnowledgeSearchResponse(BaseModel):
    """Response envelope for POST /v1/knowledge/search."""

    model_config = ConfigDict(frozen=True)

    query: str
    caller_role: AccessRole
    total_results: int = Field(ge=0)
    results: tuple[KnowledgeSearchResult, ...]


class ValidationErrorDetail(BaseModel):
    """PII-safe summary of a single Pydantic validation error (no raw inputs)."""

    model_config = ConfigDict(frozen=True)

    loc: tuple[str | int, ...]
    type: str
    msg: str


class DeadLetterRecord(BaseModel):
    """PII-scrubbed malformed subscriber record quarantined for operator triage."""

    model_config = ConfigDict(frozen=True)

    source: IngestionSource
    request_id: str | None = None
    account_id: str | None = None
    page_number: int | None = Field(default=None, ge=1)
    record_index: int = Field(ge=0)
    error_summary: str = Field(min_length=1)
    validation_errors: tuple[ValidationErrorDetail, ...] = Field(min_length=1)
    sanitized_payload: dict[str, Any] = Field(default_factory=dict)
    occurred_at: datetime


class DeadLetterRecordResponse(BaseModel):
    """Persisted dead-letter record returned by GET/PATCH /v1/dead-letters."""

    model_config = ConfigDict(frozen=True)

    dlq_id: int = Field(ge=1)
    run_id: int | None = None
    source: IngestionSource
    request_id: str | None = None
    account_id: str | None = None
    page_number: int | None = Field(default=None, ge=1)
    record_index: int = Field(ge=0)
    error_summary: str
    validation_errors: tuple[ValidationErrorDetail, ...]
    sanitized_payload: dict[str, Any]
    status: DeadLetterStatus
    occurred_at: datetime
    resolved_at: datetime | None = None


class DeadLetterStatusUpdateRequest(BaseModel):
    """Request body for PATCH /v1/dead-letters/{dlq_id}."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    status: DeadLetterStatus


class PaginatedDeadLettersResponse(BaseModel):
    """Paginated response envelope for GET /v1/dead-letters."""

    model_config = ConfigDict(frozen=True)

    page: int = Field(ge=1)
    page_size: int = Field(ge=1, le=100)
    total_items: int = Field(ge=0)
    total_pages: int = Field(ge=0)
    has_next: bool
    items: tuple[DeadLetterRecordResponse, ...]
