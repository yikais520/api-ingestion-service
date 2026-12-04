"""FastAPI application exposing churn scoring, ingestion, and reporting endpoints."""

import logging
import math
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated, cast

import httpx
import uvicorn
from fastapi import Depends, FastAPI, HTTPException, Query, Request, Security, status
from pydantic import ValidationError

from api_ingestion_service.auth import api_key_header, verify_api_key_value
from api_ingestion_service.client import (
    PermanentAPIError,
    SubscriberAPIClient,
    TransientAPIError,
)
from api_ingestion_service.config import PipelineConfig, load_config
from api_ingestion_service.loader import load_subscribers, save_churn_summary
from api_ingestion_service.logging_config import configure_logging
from api_ingestion_service.models import (
    ChurnScoreRequest,
    ChurnSummary,
    FlaggedRiskTier,
    HealthResponse,
    IngestRequest,
    PaginatedFlaggedAccountsResponse,
)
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
) -> FastAPI:
    """Build and configure the FastAPI application with managed lifespan."""

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncIterator[None]:
        config = config_override if config_override is not None else load_config()
        configure_logging(config.log_level)
        application.state.config = config
        application.state.latest_summary = None

        if config.api_base_url is not None:
            logger.info(
                "Opening shared SubscriberAPIClient pool for %s",
                config.api_base_url,
            )
            async with SubscriberAPIClient(config, transport=transport) as client:
                application.state.api_client = client
                yield
            application.state.api_client = None
            logger.info("Closed shared SubscriberAPIClient pool")
        else:
            application.state.api_client = None
            logger.info("Started API service in local JSON fallback mode")
            yield

    application = FastAPI(
        title="Subscriber Churn API Ingestion Service",
        version="0.1.0",
        description=(
            "Async subscriber ingestion and churn-risk scoring API with "
            "Pydantic v2 PII stripping, X-API-Key auth, and OAuth2 token refresh."
        ),
        lifespan=lifespan,
    )

    @application.get(
        "/healthz",
        response_model=HealthResponse,
        tags=["System"],
        summary="Service health check",
    )
    async def healthz(
        config: Annotated[PipelineConfig, Depends(get_config)],
    ) -> HealthResponse:
        """Unauthenticated liveness probe for load balancers and monitors."""
        return HealthResponse(upstream_configured=config.api_base_url is not None)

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
    ) -> ChurnSummary:
        """Validate, strip PII from, and score a caller-supplied subscriber batch."""
        summary = build_churn_summary(payload.subscribers, config)
        request.app.state.latest_summary = summary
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
        payload: IngestRequest | None = None,
    ) -> ChurnSummary:
        """Pull subscribers from the configured source and return a churn summary."""
        if api_client is not None:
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
    ) -> PaginatedFlaggedAccountsResponse:
        """Return a paginated slice of flagged accounts from the latest run."""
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

    return application


app = create_app()


def serve() -> None:
    """Run the FastAPI service via Uvicorn using validated host/port settings."""
    config = load_config()
    uvicorn.run(
        "api_ingestion_service.api:app",
        host=config.host,
        port=config.port,
    )
