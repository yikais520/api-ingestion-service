"""Inbound API key verification and outbound OAuth2 token refresh management."""

import asyncio
import logging
import secrets
import time
from collections.abc import Callable

import httpx
from fastapi import HTTPException, status
from fastapi.security import APIKeyHeader
from pydantic import BaseModel, ConfigDict, Field, SecretStr

logger = logging.getLogger(__name__)

api_key_header = APIKeyHeader(name="X-API-Key", auto_error=False)


class OAuth2TokenError(RuntimeError):
    """Raised when acquiring or refreshing an OAuth2 access token fails."""


class OAuth2TokenResponse(BaseModel):
    """Validated subset of a standard OAuth2 token endpoint response."""

    model_config = ConfigDict(frozen=True, extra="ignore")

    access_token: SecretStr
    token_type: str = "Bearer"
    expires_in: int = Field(gt=0)


def verify_api_key_value(
    provided_key: str | None,
    expected_key: SecretStr | None,
) -> None:
    """Validate an inbound X-API-Key header using constant-time comparison.

    Fails closed (503) if the server has no configured service API key, and
    returns 401 when the header is missing or does not match.

    Args:
        provided_key: Raw X-API-Key header value from the incoming request.
        expected_key: Configured SecretStr from PipelineConfig.

    Raises:
        HTTPException: 503 if auth is unconfigured, or 401 if key is invalid.
    """
    if expected_key is None:
        logger.error("Rejected request: INGESTION_SERVICE_API_KEY is not configured")
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Service authentication is not configured",
        )

    if provided_key is None or not secrets.compare_digest(
        provided_key,
        expected_key.get_secret_value(),
    ):
        logger.warning("Rejected request with missing or invalid X-API-Key")
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or missing API key",
        )


class OAuth2TokenManager:
    """Thread/coroutine-safe cache and automatic refresher for OAuth2 tokens.

    Uses ``time.monotonic`` for drift-free expiry checks and an ``asyncio.Lock``
    with double-checked locking so concurrent requests never stampede the token
    endpoint when a token expires.
    """

    def __init__(
        self,
        *,
        token_url: str,
        client_id: str,
        client_secret: SecretStr,
        scope: str | None = None,
        refresh_buffer_seconds: int = 60,
        timeout_seconds: float = 10.0,
        transport: httpx.AsyncBaseTransport | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._token_url = token_url
        self._client_id = client_id
        self._client_secret = client_secret
        self._scope = scope
        self._refresh_buffer_seconds = refresh_buffer_seconds
        self._timeout_seconds = timeout_seconds
        self._transport = transport
        self._clock = clock

        self._access_token: str | None = None
        self._expires_at: float = 0.0
        self._lock = asyncio.Lock()

    def _is_token_valid(self) -> bool:
        """Return True if a cached token exists and is outside the refresh buffer."""
        return self._access_token is not None and self._clock() < (
            self._expires_at - self._refresh_buffer_seconds
        )

    def invalidate(self) -> None:
        """Clear the cached token so the next request forces a refresh."""
        self._access_token = None
        self._expires_at = 0.0

    async def get_token(self, *, force_refresh: bool = False) -> str:
        """Return a valid OAuth2 access token, refreshing when expired or forced.

        Args:
            force_refresh: Bypass cache and request a fresh token immediately.

        Returns:
            The raw bearer access token string.

        Raises:
            OAuth2TokenError: If the token endpoint returns an error or invalid body.
        """
        if not force_refresh and self._is_token_valid() and self._access_token:
            return self._access_token

        async with self._lock:
            if not force_refresh and self._is_token_valid() and self._access_token:
                return self._access_token

            token_response = await self._fetch_new_token()
            self._access_token = token_response.access_token.get_secret_value()
            self._expires_at = self._clock() + token_response.expires_in
            logger.info(
                "Acquired fresh OAuth2 access token (expires_in=%ds)",
                token_response.expires_in,
            )
            return self._access_token

    async def _fetch_new_token(self) -> OAuth2TokenResponse:
        """Request a new access token via OAuth2 Client Credentials grant."""
        form_data: dict[str, str] = {
            "grant_type": "client_credentials",
            "client_id": self._client_id,
            "client_secret": self._client_secret.get_secret_value(),
        }
        if self._scope is not None:
            form_data["scope"] = self._scope

        try:
            async with httpx.AsyncClient(
                timeout=httpx.Timeout(self._timeout_seconds),
                transport=self._transport,
            ) as client:
                response = await client.post(
                    self._token_url,
                    data=form_data,
                    headers={"Accept": "application/json"},
                )
        except httpx.HTTPError as exc:
            msg = f"OAuth2 token request failed due to network error: {exc}"
            raise OAuth2TokenError(msg) from exc

        if response.is_error:
            msg = f"OAuth2 token endpoint returned HTTP {response.status_code}"
            raise OAuth2TokenError(msg)

        try:
            return OAuth2TokenResponse.model_validate_json(response.text)
        except ValueError as exc:
            msg = "OAuth2 token endpoint returned malformed JSON"
            raise OAuth2TokenError(msg) from exc
