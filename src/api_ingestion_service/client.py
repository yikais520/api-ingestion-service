"""Async HTTP client for paginated subscriber ingestion with retry and pooling."""

import asyncio
import logging
from types import TracebackType
from typing import Self

import httpx
from tenacity import (
    AsyncRetrying,
    before_sleep_log,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential_jitter,
)

from api_ingestion_service.auth import OAuth2TokenError, OAuth2TokenManager
from api_ingestion_service.config import PipelineConfig
from api_ingestion_service.models import SubscriberPageResponse, SubscriberRecord

logger = logging.getLogger(__name__)


class TransientAPIError(RuntimeError):
    """Retryable upstream API failure (429 rate limit or 5xx server error)."""


class PermanentAPIError(RuntimeError):
    """Non-retryable client or auth error (such as 401, 403, or 404)."""


def _is_retryable_status(status_code: int) -> bool:
    """Return True when an HTTP status code represents a transient failure."""
    return status_code == 429 or status_code >= 500


class SubscriberAPIClient:
    """Async HTTP client with connection pooling, retries, and concurrent paging."""

    def __init__(
        self,
        config: PipelineConfig,
        transport: httpx.AsyncBaseTransport | None = None,
        token_manager: OAuth2TokenManager | None = None,
    ) -> None:
        if config.api_base_url is None:
            msg = "api_base_url must be configured to use SubscriberAPIClient"
            raise ValueError(msg)

        self._config = config
        self._base_url = config.api_base_url
        self._transport = transport
        self._client: httpx.AsyncClient | None = None

        if token_manager is not None:
            self._token_manager: OAuth2TokenManager | None = token_manager
        elif (
            config.oauth_token_url is not None
            and config.oauth_client_id is not None
            and config.oauth_client_secret is not None
        ):
            self._token_manager = OAuth2TokenManager(
                token_url=config.oauth_token_url,
                client_id=config.oauth_client_id,
                client_secret=config.oauth_client_secret,
                scope=config.oauth_scope,
                refresh_buffer_seconds=config.oauth_refresh_buffer_seconds,
                timeout_seconds=config.http_timeout_seconds,
                transport=transport,
            )
        else:
            self._token_manager = None

    async def __aenter__(self) -> Self:
        """Open a pooled httpx.AsyncClient with configured timeouts and auth."""
        headers: dict[str, str] = {"Accept": "application/json"}
        if self._token_manager is None and self._config.api_key is not None:
            headers["Authorization"] = (
                f"Bearer {self._config.api_key.get_secret_value()}"
            )

        limits = httpx.Limits(
            max_connections=self._config.http_max_connections,
            max_keepalive_connections=self._config.http_max_connections,
        )
        self._client = httpx.AsyncClient(
            base_url=self._base_url,
            headers=headers,
            timeout=httpx.Timeout(self._config.http_timeout_seconds),
            limits=limits,
            transport=self._transport,
        )
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        """Close the underlying connection pool cleanly."""
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def _build_auth_headers(
        self,
        *,
        force_refresh: bool = False,
    ) -> dict[str, str]:
        """Return per-request Authorization header when OAuth2 is enabled."""
        if self._token_manager is None:
            return {}
        try:
            token = await self._token_manager.get_token(force_refresh=force_refresh)
        except OAuth2TokenError as exc:
            msg = f"Failed to obtain OAuth2 token: {exc}"
            raise PermanentAPIError(msg) from exc
        return {"Authorization": f"Bearer {token}"}

    async def fetch_page(self, page: int) -> SubscriberPageResponse:
        """Fetch and validate a single page of subscribers with backoff retries.

        Retries transient failures (429, 5xx, timeouts, network errors) using
        exponential backoff with jitter, refreshes OAuth2 tokens once on an
        unexpected 401, and fails fast on persistent 4xx client/auth errors.
        """
        if self._client is None:
            msg = "SubscriberAPIClient must be used inside an 'async with' block"
            raise RuntimeError(msg)

        retrying = AsyncRetrying(
            stop=stop_after_attempt(self._config.http_max_retries),
            wait=wait_exponential_jitter(
                multiplier=self._config.http_backoff_min_seconds,
                max=self._config.http_backoff_max_seconds,
            ),
            retry=retry_if_exception_type(
                (TransientAPIError, httpx.TimeoutException, httpx.NetworkError)
            ),
            before_sleep=before_sleep_log(logger, logging.WARNING),
            reraise=True,
        )

        async for attempt in retrying:
            with attempt:
                headers = await self._build_auth_headers()
                response = await self._client.get(
                    "/subscribers",
                    params={"page": page},
                    headers=headers,
                )
                if response.status_code == 401 and self._token_manager is not None:
                    logger.warning(
                        "Received 401 on page %d; forcing OAuth2 token refresh once",
                        page,
                    )
                    refreshed_headers = await self._build_auth_headers(
                        force_refresh=True
                    )
                    response = await self._client.get(
                        "/subscribers",
                        params={"page": page},
                        headers=refreshed_headers,
                    )

                if _is_retryable_status(response.status_code):
                    msg = f"Transient HTTP {response.status_code} on page {page}"
                    raise TransientAPIError(msg)
                if response.is_error:
                    msg = f"Permanent HTTP {response.status_code} on page {page}"
                    raise PermanentAPIError(msg)
                return SubscriberPageResponse.model_validate_json(response.text)

        msg = f"Exhausted retries fetching page {page}"
        raise TransientAPIError(msg)

    async def _fetch_page_bounded(
        self,
        page: int,
        semaphore: asyncio.Semaphore,
    ) -> SubscriberPageResponse:
        """Fetch one page while respecting the concurrency semaphore."""
        async with semaphore:
            return await self.fetch_page(page)

    async def fetch_all_subscribers(self) -> list[SubscriberRecord]:
        """Fetch page 1 to discover total_pages, then fetch remaining pages."""
        logger.info("Fetching subscriber page 1 from %s", self._base_url)
        first_page = await self.fetch_page(1)
        all_records = list(first_page.subscribers)

        if first_page.total_pages > 1:
            semaphore = asyncio.Semaphore(self._config.http_max_connections)
            remaining_pages = range(2, first_page.total_pages + 1)
            logger.info(
                "Fetching %d remaining pages concurrently (max_concurrency=%d)",
                first_page.total_pages - 1,
                self._config.http_max_connections,
            )
            pages = await asyncio.gather(
                *(
                    self._fetch_page_bounded(page_num, semaphore)
                    for page_num in remaining_pages
                )
            )
            for page_result in pages:
                all_records.extend(page_result.subscribers)

        logger.info(
            "Fetched %d subscriber records across %d page(s)",
            len(all_records),
            first_page.total_pages,
        )
        return all_records
