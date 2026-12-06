"""FastAPI service for churn scoring, ingestion, and hybrid knowledge search."""

import logging
import math
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AsyncExitStack, asynccontextmanager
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
from pydantic import ValidationError

from api_ingestion_service.auth import api_key_header, verify_api_key_value
from api_ingestion_service.client import (
    PermanentAPIError,
    SubscriberAPIClient,
    TransientAPIError,
)
from api_ingestion_service.config import PipelineConfig, load_config
from api_ingestion_service.db import DatabaseManager
from api_ingestion_service.embeddings import EmbeddingProvider, HashedNgramEmbedder
from api_ingestion_service.loader import load_subscribers, save_churn_summary
from api_ingestion_service.logging_config import (
    configure_logging,
    request_id_ctx,
    sanitize_request_id,
)
from api_ingestion_service.models import (
    ChurnScoreRequest,
    ChurnSummary,
    FlaggedRiskTier,
    HealthResponse,
    IngestionSource,
    IngestRequest,
    KnowledgeSearchRequest,
    KnowledgeSearchResponse,
    KnowledgeUpsertRequest,
    KnowledgeUpsertResponse,
    PaginatedFlaggedAccountsResponse,
)
from api_ingestion_service.repository import ChurnRepository, KnowledgeRepository
from api_ingestion_service.scoring import build_churn_summary

logger = logging.getLogger(__name__)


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
        application.state.config = config
        application.state.latest_summary = None
        application.state.api_client = None
        application.state.db = None
        application.state.churn_repo = None
        application.state.knowledge_repo = None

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
            else:
                logger.info(
                    "No database_url configured; using in-memory churn state only"
                )

            yield

        application.state.api_client = None
        application.state.db = None
        application.state.churn_repo = None
        application.state.knowledge_repo = None
        logger.info("Completed graceful shutdown of shared application pools")

    application = FastAPI(
        title="Subscriber Churn API Ingestion Service",
        version="0.3.0",
        description=(
            "Async subscriber ingestion, churn-risk scoring, PostgreSQL persistence, "
            "and pgvector + tsvector hybrid knowledge search API."
        ),
        lifespan=lifespan,
    )

    @application.middleware("http")
    async def request_context_middleware(
        request: Request,
        call_next: Callable[[Request], Awaitable[Response]],
    ) -> Response:
        """Attach X-Request-ID correlation and emit structured HTTP access logs."""
        request_id = sanitize_request_id(request.headers.get("X-Request-ID"))
        token = request_id_ctx.set(request_id)
        started_at = time.perf_counter()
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
            request_id_ctx.reset(token)

    @application.get(
        "/healthz",
        response_model=HealthResponse,
        tags=["System"],
        summary="Service health check",
    )
    async def healthz(
        config: Annotated[PipelineConfig, Depends(get_config)],
        db: Annotated[DatabaseManager | None, Depends(get_db)],
    ) -> HealthResponse:
        """Unauthenticated liveness probe with optional PostgreSQL readiness status."""
        db_configured = config.database_url is not None
        db_healthy = await db.ping() if db is not None else None
        return HealthResponse(
            upstream_configured=config.api_base_url is not None,
            database_configured=db_configured,
            database_healthy=db_healthy,
        )

    @application.post(
        "/v1/churn/score",
        response_model=ChurnSummary,
        tags=["Churn"],
        summary="Score a batch of subscriber records",
        dependencies=[Depends(require_api_key)],
    )
    async def score_churn_batch(
        payload: ChurnScoreRequest,
        request: Request,
        config: Annotated[PipelineConfig, Depends(get_config)],
        churn_repo: Annotated[ChurnRepository | None, Depends(get_churn_repo)],
    ) -> ChurnSummary:
        """Validate, strip PII from, score, and optionally persist a batch."""
        summary = build_churn_summary(payload.subscribers, config)
        request.app.state.latest_summary = summary

        if churn_repo is not None:
            try:
                await churn_repo.save_run(summary, source="inline_batch")
            except psycopg.Error as exc:
                logger.error("Failed to persist scored batch to PostgreSQL: %s", exc)
                raise HTTPException(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    detail="Database is temporarily unavailable",
                ) from exc

        logger.info(
            "Scored inline batch (processed=%d, flagged=%d, parse_errors=%d)",
            summary.total_processed,
            summary.flagged_count,
            summary.parse_errors,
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
        payload: IngestRequest | None = None,
    ) -> ChurnSummary:
        """Pull subscribers from the configured source and return a churn summary."""
        source: IngestionSource
        if api_client is not None:
            source = "upstream_api"
            try:
                subscribers = await api_client.fetch_all_subscribers()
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
                subscribers = load_subscribers(config.input_path)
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

        summary = build_churn_summary(subscribers, config)
        request.app.state.latest_summary = summary

        if churn_repo is not None:
            try:
                await churn_repo.save_run(summary, source=source)
            except psycopg.Error as exc:
                logger.error("Failed to persist ingested run to PostgreSQL: %s", exc)
                raise HTTPException(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    detail="Database is temporarily unavailable",
                ) from exc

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


def serve() -> None:
    """Run the FastAPI service via Uvicorn using validated host/port settings."""
    config = load_config()
    configure_logging(
        config.log_level,
        log_format=config.effective_log_format,
        service_name=config.service_name,
        environment=config.environment,
    )
    uvicorn.run(
        "api_ingestion_service.api:app",
        host=config.host,
        port=config.port,
        access_log=config.effective_log_format != "json",
    )
