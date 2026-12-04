"""Unit and async tests for inbound API key auth and OAuth2TokenManager."""

import asyncio

import httpx
import pytest
import respx
from fastapi import HTTPException
from pydantic import SecretStr

from api_ingestion_service.auth import (
    OAuth2TokenError,
    OAuth2TokenManager,
    verify_api_key_value,
)

TOKEN_URL = "https://auth.example.com/oauth/token"


def test_verify_api_key_fails_closed_when_unconfigured() -> None:
    """Missing server API key returns HTTP 503 instead of allowing traffic."""
    with pytest.raises(HTTPException) as exc_info:
        verify_api_key_value("any-key", expected_key=None)
    assert exc_info.value.status_code == 503


@pytest.mark.parametrize("provided_key", [None, "", "wrong-key"])
def test_verify_api_key_rejects_missing_or_wrong_key(
    provided_key: str | None,
) -> None:
    """Missing or mismatched X-API-Key raises HTTP 401."""
    with pytest.raises(HTTPException) as exc_info:
        verify_api_key_value(provided_key, expected_key=SecretStr("correct-key"))
    assert exc_info.value.status_code == 401


def test_verify_api_key_accepts_exact_match() -> None:
    """Matching X-API-Key passes silently."""
    verify_api_key_value("correct-key", expected_key=SecretStr("correct-key"))


async def test_oauth2_caches_token_and_sends_client_credentials(
    respx_mock: respx.MockRouter,
) -> None:
    """Subsequent get_token() calls reuse the cached token without extra HTTP calls."""
    route = respx_mock.post(TOKEN_URL).mock(
        return_value=httpx.Response(
            200,
            json={"access_token": "tok-1", "token_type": "Bearer", "expires_in": 300},
        )
    )
    manager = OAuth2TokenManager(
        token_url=TOKEN_URL,
        client_id="svc-client",
        client_secret=SecretStr("svc-secret"),
        scope="subscribers:read",
    )

    first = await manager.get_token()
    second = await manager.get_token()

    assert first == "tok-1"
    assert second == "tok-1"
    assert route.call_count == 1

    request_body = route.calls.last.request.content.decode("utf-8")
    assert "grant_type=client_credentials" in request_body
    assert "client_id=svc-client" in request_body
    assert "client_secret=svc-secret" in request_body
    assert "scope=subscribers%3Aread" in request_body


async def test_oauth2_refreshes_when_entering_refresh_buffer(
    respx_mock: respx.MockRouter,
) -> None:
    """Injectable monotonic clock triggers proactive refresh at expires_at - buffer."""
    now = 1000.0
    route = respx_mock.post(TOKEN_URL).mock(
        side_effect=[
            httpx.Response(200, json={"access_token": "tok-1", "expires_in": 300}),
            httpx.Response(200, json={"access_token": "tok-2", "expires_in": 300}),
        ]
    )
    manager = OAuth2TokenManager(
        token_url=TOKEN_URL,
        client_id="svc-client",
        client_secret=SecretStr("svc-secret"),
        refresh_buffer_seconds=60,
        clock=lambda: now,
    )

    assert await manager.get_token() == "tok-1"

    # Still 1 second before the 60s refresh buffer (1000 + 300 - 60 = 1240)
    now = 1239.0
    assert await manager.get_token() == "tok-1"
    assert route.call_count == 1

    # Exactly inside the refresh buffer -> triggers proactive refresh
    now = 1240.0
    assert await manager.get_token() == "tok-2"
    assert route.call_count == 2


async def test_oauth2_invalidate_and_force_refresh(
    respx_mock: respx.MockRouter,
) -> None:
    """invalidate() and force_refresh=True both bypass the cached token."""
    route = respx_mock.post(TOKEN_URL).mock(
        side_effect=[
            httpx.Response(200, json={"access_token": "tok-1", "expires_in": 3600}),
            httpx.Response(200, json={"access_token": "tok-2", "expires_in": 3600}),
            httpx.Response(200, json={"access_token": "tok-3", "expires_in": 3600}),
        ]
    )
    manager = OAuth2TokenManager(
        token_url=TOKEN_URL,
        client_id="svc-client",
        client_secret=SecretStr("svc-secret"),
    )

    assert await manager.get_token() == "tok-1"
    assert await manager.get_token(force_refresh=True) == "tok-2"
    manager.invalidate()
    assert await manager.get_token() == "tok-3"
    assert route.call_count == 3


async def test_oauth2_deduplicates_concurrent_refreshes_with_lock(
    respx_mock: respx.MockRouter,
) -> None:
    """Concurrent get_token() calls trigger only one HTTP token request."""

    async def slow_token_endpoint(_request: httpx.Request) -> httpx.Response:
        await asyncio.sleep(0.02)
        return httpx.Response(
            200,
            json={"access_token": "shared-tok", "expires_in": 300},
        )

    route = respx_mock.post(TOKEN_URL).mock(side_effect=slow_token_endpoint)
    manager = OAuth2TokenManager(
        token_url=TOKEN_URL,
        client_id="svc-client",
        client_secret=SecretStr("svc-secret"),
    )

    tokens = await asyncio.gather(*(manager.get_token() for _ in range(10)))

    assert tokens == ["shared-tok"] * 10
    assert route.call_count == 1


@pytest.mark.parametrize(
    "mock_effect",
    [
        httpx.Response(401, json={"error": "invalid_client"}),
        httpx.Response(500, text="internal error"),
        httpx.Response(200, text="not-valid-json"),
        httpx.ConnectError("connection refused"),
    ],
)
async def test_oauth2_raises_token_error_on_failures(
    respx_mock: respx.MockRouter,
    mock_effect: httpx.Response | Exception,
) -> None:
    """HTTP errors, malformed JSON, and network errors raise OAuth2TokenError."""
    respx_mock.post(TOKEN_URL).mock(side_effect=mock_effect)
    manager = OAuth2TokenManager(
        token_url=TOKEN_URL,
        client_id="svc-client",
        client_secret=SecretStr("svc-secret"),
    )

    with pytest.raises(OAuth2TokenError):
        await manager.get_token()
