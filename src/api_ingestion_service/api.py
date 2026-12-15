"""FastAPI service for churn scoring, ingestion, DLQ triage, and hybrid search."""

import asyncio
import logging
import math
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AsyncExitStack, asynccontextmanager
from types import FrameType
from typing import Annotated, cast

import httpx
import psycopg
import uvicorn
from fastapi import (
    Depends,
    FastAPI,
    HTTPException,
    Query,
    Request,
    Response,
    Security,
    status,
)
from fastapi import (
    Path as FastAPIPath,
)
from fastapi.responses import JSONResponse
from pydantic import ValidationError

from api_ingestion_service.auth import api_key_header, verify_api_key_value
from api_ingestion_service.client import (
    PermanentAPIError,
    SubscriberAPIClient,
    TransientAPIError,
)
from api_ingestion_service.config import PipelineConfig, load_config
from api_ingestion_service.db import DatabaseManager
from api_ingestion_service.dead_letter import (
    InMemoryDeadLetterStore,
    ValidationBatchResult,
    append_dead_letters_jsonl,
    partition_subscriber_records,
)
from api_ingestion_service.embeddings import EmbeddingProvider, HashedNgramEmbedder
from api_ingestion_service.loader import load_subscribers_with_dlq, save_churn_summary
from api_ingestion_service.logging_config import (
    configure_logging,
    request_id_ctx,
    sanitize_request_id,
)
from api_ingestion_service.models import (
    ChurnBatchScoreRequest,
    ChurnScoreRequest,
    ChurnSummary,
    DeadLetterRecordResponse,
    DeadLetterStatus,
    DeadLetterStatusUpdateRequest,
    FlaggedRiskTier,
    HealthResponse,
    HealthStatus,
    IngestionSource,
    IngestRequest,
    KnowledgeSearchRequest,
    KnowledgeSearchResponse,
    KnowledgeUpsertRequest,
    KnowledgeUpsertResponse,
    PaginatedDeadLettersResponse,
    PaginatedFlaggedAccountsResponse,
    ReadinessResponse,
)
from api_ingestion_service.repository import (
    ChurnRepository,
    DeadLetterRepository,
    KnowledgeRepository,
)
from api_ingestion_service.scoring import build_churn_summary

logger = logging.getLogger(__name__)

_PROBE_PATHS = frozenset({"/healthz", "/readyz"})


class ShutdownState:
    """Tracks graceful shutdown state and drains in-flight HTTP requests."""

    def __init__(self) -> None:
        self._shutting_down = False
        self._in_flight = 0
        self._drained = asyncio.Event()
        self._drained.set()

    @property
    def shutting_down(self) -> bool:
        """Return True once shutdown has been initiated."""
        return self._shutting_down

    @property
    def in_flight_requests(self) -> int:
        """Return count of active non-probe HTTP requests."""
        return self._in_flight

    def begin_shutdown(self, *, reason: str = "lifespan_shutdown") -> None:
        """Mark the service as draining so /readyz fails and new traffic stops."""
        if self._shutting_down:
            return
        self._shutting_down = True
        logger.info(
            "Graceful shutdown initiated (reason=%s, in_flight_requests=%d)",
            reason,
            self._in_flight,
        )

    def track_request_start(self) -> None:
        """Increment in-flight request count and clear the drained event."""
        self._in_flight += 1
        self._drained.clear()

    def track_request_end(self) -> None:
        """Decrement in-flight request count and signal when fully drained."""
        if self._in_flight > 0:
            self._in_flight -= 1
        if self._in_flight == 0:
            self._drained.set()

    async def wait_for_drain(self, timeout_seconds: float) -> bool:
        """Wait up to ``timeout_seconds`` for in-flight requests to finish.

        Returns:
            ``True`` if all active requests completed before the deadline,
            otherwise ``False``.
        """
        if self._in_flight == 0:
            return True
        logger.info(
            "Waiting up to %.1fs for %d in-flight request(s) to drain",
            timeout_seconds,
            self._in_flight,
        )
        try:
            await asyncio.wait_for(self._drained.wait(), timeout=timeout_seconds)
        except TimeoutError:
            logger.warning(
                "Graceful shutdown drain timed out after %.1fs "
                "(remaining_in_flight=%d)",
                timeout_seconds,
                self._in_flight,
            )
            return False
        logger.info("All in-flight requests drained cleanly")
        return True


def get_config(request: Request) -> PipelineConfig:
    """Return the validated PipelineConfig stored on application state."""
    config = getattr(request.app.state, "config", None)
    if isinstance(config, PipelineConfig):
        return config
    loaded = load_config()
    request.app.state.config = loaded
    return loaded


def get_api_client(request: Request) -> SubscriberAPIClient | None:
    """Return the shared upstream SubscriberAPIClient if configured."""
    return cast(
        SubscriberAPIClient | None,
        getattr(request.app.state, "api_client", None),
    )


def get_db(request: Request) -> DatabaseManager | None:
    """Return the shared PostgreSQL DatabaseManager if configured."""
    return cast(
        DatabaseManager | None,
        getattr(request.app.state, "db", None),
    )


def get_churn_repo(request: Request) -> ChurnRepository | None:
    """Return the PostgreSQL ChurnRepository when database persistence is enabled."""
    return cast(
        ChurnRepository | None,
        getattr(request.app.state, "churn_repo", None),
    )


def get_knowledge_repo(request: Request) -> KnowledgeRepository | None:
    """Return the pgvector KnowledgeRepository when database persistence is enabled."""
    return cast(
        KnowledgeRepository | None,
        getattr(request.app.state, "knowledge_repo", None),
    )


def get_dead_letter_repo(request: Request) -> DeadLetterRepository | None:
    """Return the PostgreSQL DeadLetterRepository when database persistence is on."""
    return cast(
        DeadLetterRepository | None,
        getattr(request.app.state, "dead_letter_repo", None),
    )


def get_dead_letter_store(request: Request) -> InMemoryDeadLetterStore:
    """Return the bounded in-memory DeadLetterStore used in stateless mode."""
    store = getattr(request.app.state, "dead_letter_store", None)
    if isinstance(store, InMemoryDeadLetterStore):
        return store
    created = InMemoryDeadLetterStore()
    request.app.state.dead_letter_store = created
    return created


def get_shutdown_state(request: Request) -> ShutdownState:
    """Return the application ShutdownState coordinator."""
    state = getattr(request.app.state, "shutdown_state", None)
    if isinstance(state, ShutdownState):
        return state
    created = ShutdownState()
    request.app.state.shutdown_state = created
    return created


def require_api_key(
    provided_key: Annotated[str | None, Security(api_key_header)],
    config: Annotated[PipelineConfig, Depends(get_config)],
) -> None:
    """FastAPI dependency enforcing inbound X-API-Key authentication."""
    verify_api_key_value(provided_key, config.service_api_key)


def create_app(
    *,
    config_override: PipelineConfig | None = None,
    transport: httpx.AsyncBaseTransport | None = None,
    embedder: EmbeddingProvider | None = None,
) -> FastAPI:
    """Build and configure the FastAPI application with managed lifespan."""

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncIterator[None]:
        config = config_override if config_override is not None else load_config()
        configure_logging(
            config.log_level,
            log_format=config.effective_log_format,
            service_name=config.service_name,
            environment=config.environment,
        )
        shutdown_state = ShutdownState()
        application.state.config = config
        application.state.shutdown_state = shutdown_state
        application.state.latest_summary = None
        application.state.api_client = None
        application.state.db = None
        application.state.churn_repo = None
        application.state.knowledge_repo = None
        application.state.dead_letter_repo = None
        application.state.dead_letter_store = InMemoryDeadLetterStore(
            max_records=config.dead_letter_max_memory_records
        )

        resolved_embedder: EmbeddingProvider = (
            embedder if embedder is not None else HashedNgramEmbedder()
        )

        async with AsyncExitStack() as stack:
            if config.api_base_url is not None:
                logger.info(
                    "Opening shared SubscriberAPIClient pool for %s",
                    config.api_base_url,
                )
                client = await stack.enter_async_context(
                    SubscriberAPIClient(config, transport=transport)
                )
                application.state.api_client = client
            else:
                logger.info("Started API service in local JSON fallback mode")

            if config.database_url is not None:
                db = await stack.enter_async_context(
                    DatabaseManager(
                        config.database_url.get_secret_value(),
                        min_size=config.db_pool_min_size,
                        max_size=config.db_pool_max_size,
                        timeout=config.db_pool_timeout_seconds,
                    )
                )
                application.state.db = db
                application.state.churn_repo = ChurnRepository(db)
                application.state.knowledge_repo = KnowledgeRepository(
                    db,
                    resolved_embedder,
                )
                application.state.dead_letter_repo = DeadLetterRepository(db)
            else:
                logger.info(
                    "No database_url configured; using in-memory churn and DLQ state"
                )

            try:
                yield
            finally:
                # Mark unready and drain in-flight requests BEFORE closing shared pools
                shutdown_state.begin_shutdown(reason="lifespan_shutdown")
                await shutdown_state.wait_for_drain(config.shutdown_timeout_seconds)

        application.state.api_client = None
        application.state.db = None
        application.state.churn_repo = None
        application.state.knowledge_repo = None
        application.state.dead_letter_repo = None
        logger.info("Completed graceful shutdown of shared application pools")

    application = FastAPI(
        title="Subscriber Churn API Ingestion Service",
        version="0.4.0",
        description=(
            "Async subscriber ingestion, churn-risk scoring, PII-safe dead-letter "
            "handling, PostgreSQL persistence, and pgvector + tsvector hybrid "
            "knowledge search API."
        ),
        lifespan=lifespan,
    )

    @application.middleware("http")
    async def request_context_middleware(
        request: Request,
        call_next: Callable[[Request], Awaitable[Response]],
    ) -> Response:
        """Attach X-Request-ID, enforce shutdown draining, and emit access logs."""
        request_id = sanitize_request_id(request.headers.get("X-Request-ID"))
        token = request_id_ctx.set(request_id)
        started_at = time.perf_counter()
        is_probe = request.url.path in _PROBE_PATHS
        shutdown_state = get_shutdown_state(request)

        if not is_probe and shutdown_state.shutting_down:
            duration_ms = round((time.perf_counter() - started_at) * 1000.0, 2)
            logger.warning(
                "Rejected request during graceful shutdown",
                extra={
                    "method": request.method,
                    "path": request.url.path,
                    "status_code": status.HTTP_503_SERVICE_UNAVAILABLE,
                    "duration_ms": duration_ms,
                },
            )
            request_id_ctx.reset(token)
            return JSONResponse(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                content={"detail": "Service is shutting down; retry shortly"},
                headers={
                    "X-Request-ID": request_id,
                    "Retry-After": "5",
                    "Connection": "close",
                },
            )

        if not is_probe:
            shutdown_state.track_request_start()

        try:
            response = await call_next(request)
        except Exception:
            duration_ms = round((time.perf_counter() - started_at) * 1000.0, 2)
            logger.exception(
                "HTTP request failed",
                extra={
                    "method": request.method,
                    "path": request.url.path,
                    "status_code": 500,
                    "duration_ms": duration_ms,
                },
            )
            raise
        else:
            duration_ms = round((time.perf_counter() - started_at) * 1000.0, 2)
            response.headers["X-Request-ID"] = request_id
            logger.info(
                "HTTP request completed",
                extra={
                    "method": request.method,
                    "path": request.url.path,
                    "status_code": response.status_code,
                    "duration_ms": duration_ms,
                },
            )
            return response
        finally:
            if not is_probe:
                shutdown_state.track_request_end()
            request_id_ctx.reset(token)

    @application.get(
        "/healthz",
        response_model=HealthResponse,
        tags=["System"],
        summary="Process liveness health check",
    )
    async def healthz(
        config: Annotated[PipelineConfig, Depends(get_config)],
        db: Annotated[DatabaseManager | None, Depends(get_db)],
    ) -> HealthResponse:
        """Unauthenticated liveness probe reporting process and optional DB health.

        Always returns HTTP 200 while the event loop is alive so transient
        database blips do not trigger orchestrator restart loops; use
        ``GET /readyz`` for traffic-routing readiness checks.
        """
        db_configured = config.database_url is not None
        db_healthy = await db.ping() if db is not None else None
        health_status: HealthStatus = (
            "degraded" if (db_configured and db_healthy is not True) else "ok"
        )
        return HealthResponse(
            status=health_status,
            service=config.service_name,
            upstream_configured=config.api_base_url is not None,
            database_configured=db_configured,
            database_healthy=db_healthy,
        )

    @application.get(
        "/readyz",
        response_model=ReadinessResponse,
        responses={
            status.HTTP_503_SERVICE_UNAVAILABLE: {
                "model": ReadinessResponse,
                "description": "Service is draining or database dependency is down",
            }
        },
        tags=["System"],
        summary="Traffic readiness and graceful-drain probe",
    )
    async def readyz(
        response: Response,
        config: Annotated[PipelineConfig, Depends(get_config)],
        db: Annotated[DatabaseManager | None, Depends(get_db)],
        shutdown_state: Annotated[ShutdownState, Depends(get_shutdown_state)],
    ) -> ReadinessResponse:
        """Unauthenticated readiness probe returning 503 when draining or DB is down."""
        db_configured = config.database_url is not None

        if shutdown_state.shutting_down:
            response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
            return ReadinessResponse(
                status="not_ready",
                service=config.service_name,
                shutting_down=True,
                in_flight_requests=shutdown_state.in_flight_requests,
                database_configured=db_configured,
                database_healthy=None,
                reason="shutting_down",
            )

        db_healthy: bool | None = None
        if db_configured:
            db_healthy = await db.ping() if db is not None else False
            if not db_healthy:
                response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
                return ReadinessResponse(
                    status="not_ready",
                    service=config.service_name,
                    shutting_down=False,
                    in_flight_requests=shutdown_state.in_flight_requests,
                    database_configured=True,
                    database_healthy=False,
                    reason="database_unavailable",
                )

        return ReadinessResponse(
            status="ready",
            service=config.service_name,
            shutting_down=False,
            in_flight_requests=shutdown_state.in_flight_requests,
            database_configured=db_configured,
            database_healthy=db_healthy,
            reason=None,
        )

    @application.post(
        "/v1/churn/score",
        response_model=ChurnSummary,
        tags=["Churn"],
        summary="Score a batch of subscriber records with optional DLQ quarantine",
        dependencies=[Depends(require_api_key)],
    )
    async def score_churn_batch(
        payload: ChurnBatchScoreRequest,
        request: Request,
        config: Annotated[PipelineConfig, Depends(get_config)],
        churn_repo: Annotated[ChurnRepository | None, Depends(get_churn_repo)],
        dead_letter_store: Annotated[
            InMemoryDeadLetterStore,
            Depends(get_dead_letter_store),
        ],
    ) -> ChurnSummary:
        """Validate, strip PII, quarantine malformed records (optional), and score."""
        if not payload.quarantine_invalid:
            try:
                strict_payload = ChurnScoreRequest.model_validate(
                    {"subscribers": payload.subscribers}
                )
            except ValidationError as exc:
                raise HTTPException(
                    status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                    detail=exc.errors(include_input=False, include_url=False),
                ) from exc
            batch = ValidationBatchResult(
                valid_records=strict_payload.subscribers,
                dead_letters=(),
            )
        else:
            batch = partition_subscriber_records(
                payload.subscribers,
                source="inline_batch",
                request_id=request_id_ctx.get(),
            )

        summary = build_churn_summary(
            batch.valid_records,
            config,
            dead_letter_count=len(batch.dead_letters),
        )
        request.app.state.latest_summary = summary

        if churn_repo is not None:
            try:
                await churn_repo.save_run(
                    summary,
                    source="inline_batch",
                    dead_letters=batch.dead_letters,
                )
            except psycopg.Error as exc:
                logger.error("Failed to persist scored batch to PostgreSQL: %s", exc)
                raise HTTPException(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    detail="Database is temporarily unavailable",
                ) from exc
        elif batch.dead_letters:
            dead_letter_store.save_records(batch.dead_letters)

        if batch.dead_letters and config.dead_letter_path is not None:
            append_dead_letters_jsonl(batch.dead_letters, config.dead_letter_path)

        logger.info(
            "Scored inline batch (processed=%d, flagged=%d, parse_errors=%d, "
            "dead_letters=%d)",
            summary.total_processed,
            summary.flagged_count,
            summary.parse_errors,
            summary.dead_letter_count,
        )
        return summary

    @application.post(
        "/v1/churn/ingest",
        response_model=ChurnSummary,
        tags=["Churn"],
        summary="Ingest subscribers from upstream API or local JSON and score",
        dependencies=[Depends(require_api_key)],
    )
    async def ingest_and_score(
        request: Request,
        config: Annotated[PipelineConfig, Depends(get_config)],
        api_client: Annotated[SubscriberAPIClient | None, Depends(get_api_client)],
        churn_repo: Annotated[ChurnRepository | None, Depends(get_churn_repo)],
        dead_letter_store: Annotated[
            InMemoryDeadLetterStore,
            Depends(get_dead_letter_store),
        ],
        payload: IngestRequest | None = None,
    ) -> ChurnSummary:
        """Pull subscribers, quarantine malformed records to DLQ, and score."""
        current_request_id = request_id_ctx.get()
        source: IngestionSource
        if api_client is not None:
            source = "upstream_api"
            try:
                batch = await api_client.fetch_all_subscribers_with_dlq(
                    request_id=current_request_id
                )
            except PermanentAPIError as exc:
                logger.error("Upstream permanent API error during ingest: %s", exc)
                raise HTTPException(
                    status_code=status.HTTP_502_BAD_GATEWAY,
                    detail="Upstream subscriber API rejected the request",
                ) from exc
            except (TransientAPIError, httpx.HTTPError) as exc:
                logger.warning("Upstream transient error during ingest: %s", exc)
                raise HTTPException(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    detail="Upstream subscriber API is temporarily unavailable",
                ) from exc
        else:
            source = "local_json"
            try:
                batch = load_subscribers_with_dlq(
                    config.input_path,
                    request_id=current_request_id,
                )
            except FileNotFoundError as exc:
                logger.error("Local input file missing: %s", config.input_path)
                raise HTTPException(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    detail="Local subscriber source file is unavailable",
                ) from exc
            except ValidationError as exc:
                logger.error("Local input file failed schema validation: %s", exc)
                raise HTTPException(
                    status_code=status.HTTP_502_BAD_GATEWAY,
                    detail="Subscriber source payload failed validation",
                ) from exc

        summary = build_churn_summary(
            batch.valid_records,
            config,
            dead_letter_count=len(batch.dead_letters),
        )
        request.app.state.latest_summary = summary

        if churn_repo is not None:
            try:
                await churn_repo.save_run(
                    summary,
                    source=source,
                    dead_letters=batch.dead_letters,
                )
            except psycopg.Error as exc:
                logger.error("Failed to persist ingested run to PostgreSQL: %s", exc)
                raise HTTPException(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    detail="Database is temporarily unavailable",
                ) from exc
        elif batch.dead_letters:
            dead_letter_store.save_records(batch.dead_letters)

        if batch.dead_letters and config.dead_letter_path is not None:
            append_dead_letters_jsonl(batch.dead_letters, config.dead_letter_path)

        if payload is not None and payload.persist_report:
            save_churn_summary(summary, config.output_path)

        return summary

    @application.get(
        "/v1/churn/flagged",
        response_model=PaginatedFlaggedAccountsResponse,
        tags=["Churn"],
        summary="List flagged churn-risk accounts with pagination and filtering",
        dependencies=[Depends(require_api_key)],
    )
    async def list_flagged_accounts(
        request: Request,
        churn_repo: Annotated[ChurnRepository | None, Depends(get_churn_repo)],
        page: Annotated[
            int,
            Query(ge=1, description="1-indexed page number"),
        ] = 1,
        page_size: Annotated[
            int,
            Query(ge=1, le=100, description="Maximum number of accounts per page"),
        ] = 20,
        risk_tier: Annotated[
            FlaggedRiskTier | None,
            Query(description="Optional filter for HIGH or MEDIUM risk accounts"),
        ] = None,
        plan_tier: Annotated[
            str | None,
            Query(min_length=1, description="Optional filter by subscriber plan tier"),
        ] = None,
    ) -> PaginatedFlaggedAccountsResponse:
        """Return a paginated slice of flagged accounts from Postgres or memory."""
        if churn_repo is not None:
            try:
                return await churn_repo.list_flagged_accounts(
                    page=page,
                    page_size=page_size,
                    risk_tier=risk_tier,
                    plan_tier=plan_tier,
                )
            except psycopg.Error as exc:
                logger.error("Failed to query flagged accounts from Postgres: %s", exc)
                raise HTTPException(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    detail="Database is temporarily unavailable",
                ) from exc

        latest_summary = cast(
            ChurnSummary | None,
            getattr(request.app.state, "latest_summary", None),
        )
        if latest_summary is None:
            return PaginatedFlaggedAccountsResponse(
                generated_at=None,
                page=page,
                page_size=page_size,
                total_items=0,
                total_pages=0,
                has_next=False,
                items=(),
            )

        accounts = latest_summary.flagged_accounts
        if risk_tier is not None:
            accounts = tuple(
                account for account in accounts if account.risk_tier == risk_tier
            )
        if plan_tier is not None:
            accounts = tuple(
                account for account in accounts if account.plan_tier == plan_tier
            )

        total_items = len(accounts)
        total_pages = math.ceil(total_items / page_size) if total_items > 0 else 0
        start = (page - 1) * page_size
        end = start + page_size

        return PaginatedFlaggedAccountsResponse(
            generated_at=latest_summary.generated_at,
            page=page,
            page_size=page_size,
            total_items=total_items,
            total_pages=total_pages,
            has_next=page < total_pages,
            items=accounts[start:end],
        )

    @application.get(
        "/v1/dead-letters",
        response_model=PaginatedDeadLettersResponse,
        tags=["Dead-Letter Queue"],
        summary="List PII-scrubbed malformed subscriber records quarantined to DLQ",
        dependencies=[Depends(require_api_key)],
    )
    async def list_dead_letters(
        dead_letter_repo: Annotated[
            DeadLetterRepository | None,
            Depends(get_dead_letter_repo),
        ],
        dead_letter_store: Annotated[
            InMemoryDeadLetterStore,
            Depends(get_dead_letter_store),
        ],
        page: Annotated[
            int,
            Query(ge=1, description="1-indexed page number"),
        ] = 1,
        page_size: Annotated[
            int,
            Query(ge=1, le=100, description="Maximum number of records per page"),
        ] = 20,
        dlq_status: Annotated[
            DeadLetterStatus | None,
            Query(
                alias="status",
                description="Optional filter by pending, replayed, or discarded",
            ),
        ] = None,
        source: Annotated[
            IngestionSource | None,
            Query(description="Optional filter by ingestion source"),
        ] = None,
    ) -> PaginatedDeadLettersResponse:
        """Return newest-first paginated dead-letter records from Postgres or memory."""
        if dead_letter_repo is not None:
            try:
                return await dead_letter_repo.list_records(
                    page=page,
                    page_size=page_size,
                    status=dlq_status,
                    source=source,
                )
            except psycopg.Error as exc:
                logger.error(
                    "Failed to list dead-letter records from Postgres: %s", exc
                )
                raise HTTPException(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    detail="Database is temporarily unavailable",
                ) from exc

        return dead_letter_store.list_records(
            page=page,
            page_size=page_size,
            status=dlq_status,
            source=source,
        )

    @application.patch(
        "/v1/dead-letters/{dlq_id}",
        response_model=DeadLetterRecordResponse,
        tags=["Dead-Letter Queue"],
        summary="Update triage status of a quarantined dead-letter record",
        dependencies=[Depends(require_api_key)],
    )
    async def update_dead_letter_status(
        dlq_id: Annotated[int, FastAPIPath(ge=1, description="Dead-letter record ID")],
        payload: DeadLetterStatusUpdateRequest,
        dead_letter_repo: Annotated[
            DeadLetterRepository | None,
            Depends(get_dead_letter_repo),
        ],
        dead_letter_store: Annotated[
            InMemoryDeadLetterStore,
            Depends(get_dead_letter_store),
        ],
    ) -> DeadLetterRecordResponse:
        """Mark a dead-letter record as replayed, discarded, or pending."""
        if dead_letter_repo is not None:
            try:
                updated = await dead_letter_repo.update_status(dlq_id, payload.status)
            except psycopg.Error as exc:
                logger.error("Failed to update dead-letter status in Postgres: %s", exc)
                raise HTTPException(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    detail="Database is temporarily unavailable",
                ) from exc
        else:
            updated = dead_letter_store.update_status(dlq_id, payload.status)

        if updated is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Dead-letter record {dlq_id} not found",
            )
        return updated

    @application.post(
        "/v1/knowledge/documents",
        response_model=KnowledgeUpsertResponse,
        tags=["Knowledge"],
        summary="Upsert retention playbooks and notes with pgvector embeddings",
        dependencies=[Depends(require_api_key)],
    )
    async def upsert_knowledge_documents(
        payload: KnowledgeUpsertRequest,
        knowledge_repo: Annotated[
            KnowledgeRepository | None,
            Depends(get_knowledge_repo),
        ],
    ) -> KnowledgeUpsertResponse:
        """Embed and upsert retention knowledge documents into PostgreSQL + pgvector."""
        if knowledge_repo is None:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail=(
                    "Knowledge store requires INGESTION_DATABASE_URL "
                    "to be configured"
                ),
            )

        try:
            doc_ids = await knowledge_repo.upsert_documents(payload.documents)
        except psycopg.Error as exc:
            logger.error("Failed to upsert knowledge documents: %s", exc)
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Database is temporarily unavailable",
            ) from exc

        return KnowledgeUpsertResponse(
            upserted_count=len(doc_ids),
            doc_ids=doc_ids,
        )

    @application.post(
        "/v1/knowledge/search",
        response_model=KnowledgeSearchResponse,
        tags=["Knowledge"],
        summary="Hybrid vector + full-text search with RBAC and metadata filters",
        dependencies=[Depends(require_api_key)],
    )
    async def search_knowledge_documents(
        payload: KnowledgeSearchRequest,
        knowledge_repo: Annotated[
            KnowledgeRepository | None,
            Depends(get_knowledge_repo),
        ],
    ) -> KnowledgeSearchResponse:
        """Execute SQL-level RRF hybrid search across retention knowledge documents."""
        if knowledge_repo is None:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail=(
                    "Knowledge store requires INGESTION_DATABASE_URL "
                    "to be configured"
                ),
            )

        try:
            results = await knowledge_repo.hybrid_search(payload)
        except psycopg.Error as exc:
            logger.error("Hybrid knowledge search query failed: %s", exc)
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Database is temporarily unavailable",
            ) from exc

        return KnowledgeSearchResponse(
            query=payload.query,
            caller_role=payload.caller_role,
            total_results=len(results),
            results=results,
        )

    return application


app = create_app()


class _GracefulUvicornServer(uvicorn.Server):
    """Uvicorn server subclass that flips ShutdownState immediately on SIGTERM."""

    def handle_exit(self, sig: int, frame: FrameType | None) -> None:
        shutdown_state = getattr(app.state, "shutdown_state", None)
        if isinstance(shutdown_state, ShutdownState):
            shutdown_state.begin_shutdown(reason=f"signal_{sig}")
        super().handle_exit(sig, frame)


def serve() -> None:
    """Run the FastAPI service via Uvicorn with graceful shutdown draining."""
    config = load_config()
    configure_logging(
        config.log_level,
        log_format=config.effective_log_format,
        service_name=config.service_name,
        environment=config.environment,
    )
    uvicorn_config = uvicorn.Config(
        app=app,
        host=config.host,
        port=config.port,
        access_log=config.effective_log_format != "json",
        timeout_graceful_shutdown=int(math.ceil(config.shutdown_timeout_seconds)),
    )
    server = _GracefulUvicornServer(uvicorn_config)
    server.run()
