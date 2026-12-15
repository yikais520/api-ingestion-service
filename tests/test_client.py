"""Async HTTP client tests using pytest-asyncio and respx mocking."""

from typing import Any

import httpx
import pytest
import respx
from pydantic import SecretStr

from api_ingestion_service.client import (
    PermanentAPIError,
    SubscriberAPIClient,
    TransientAPIError,
)
from api_ingestion_service.config import PipelineConfig

BASE_URL = "https://api.example.com"
TOKEN_URL = "https://auth.example.com/oauth/token"


def _make_page_payload(
    *,
    page: int,
    total_pages: int,
    account_id: str,
) -> dict[str, Any]:
    """Build a valid SubscriberPageResponse JSON dict with PII included."""
    return {
        "page": page,
        "total_pages": total_pages,
        "fetched_at": "2026-12-03T18:00:00Z",
        "subscribers": [
            {
                "account_id": account_id,
                "customer_name": "PII Should Drop",
                "email": "drop@example.com",
                "plan_tier": "Magenta Max",
                "monthly_arpu": 85.0,
                "tenure_months": 4,
                "support_tickets_30d": 3,
                "dropped_call_rate": 0.04,
                "autopay_enabled": True,
                "promo_expiring_days": 30,
            }
        ],
    }


def _fast_retry_config(**overrides: Any) -> PipelineConfig:
    """Build a PipelineConfig with millisecond backoffs for fast unit tests."""
    defaults: dict[str, Any] = {
        "_env_file": None,
        "api_base_url": BASE_URL,
        "api_key": SecretStr("static-upstream-key"),
        "http_max_retries": 3,
        "http_backoff_min_seconds": 0.001,
        "http_backoff_max_seconds": 0.002,
    }
    defaults.update(overrides)
    return PipelineConfig(**defaults)


def test_client_requires_api_base_url() -> None:
    """SubscriberAPIClient fails fast if api_base_url is not configured."""
    cfg = PipelineConfig(_env_file=None)  # type: ignore[call-arg]
    with pytest.raises(ValueError, match="api_base_url"):
        SubscriberAPIClient(cfg)


async def test_fetch_page_outside_context_manager_raises() -> None:
    """Calling fetch_page without 'async with' raises RuntimeError."""
    client = SubscriberAPIClient(_fast_retry_config())
    with pytest.raises(RuntimeError, match="async with"):
        await client.fetch_page(1)


async def test_fetch_all_subscribers_paginates_concurrently_and_sends_bearer_key(
    respx_mock: respx.MockRouter,
) -> None:
    """fetch_all_subscribers fetches page 1 then remaining pages, stripping PII."""
    r1 = respx_mock.get(f"{BASE_URL}/subscribers", params={"page": "1"}).mock(
        return_value=httpx.Response(
            200,
            json=_make_page_payload(page=1, total_pages=3, account_id="ACC-1"),
        )
    )
    r2 = respx_mock.get(f"{BASE_URL}/subscribers", params={"page": "2"}).mock(
        return_value=httpx.Response(
            200,
            json=_make_page_payload(page=2, total_pages=3, account_id="ACC-2"),
        )
    )
    r3 = respx_mock.get(f"{BASE_URL}/subscribers", params={"page": "3"}).mock(
        return_value=httpx.Response(
            200,
            json=_make_page_payload(page=3, total_pages=3, account_id="ACC-3"),
        )
    )

    async with SubscriberAPIClient(_fast_retry_config()) as client:
        records = await client.fetch_all_subscribers()

    assert [r.account_id for r in records] == ["ACC-1", "ACC-2", "ACC-3"]
    assert all("email" not in r.model_dump() for r in records)
    assert r1.call_count == 1
    assert r2.call_count == 1
    assert r3.call_count == 1
    assert r1.calls.last.request.headers["authorization"] == (
        "Bearer static-upstream-key"
    )


async def test_fetch_page_retries_transient_429_and_503_then_succeeds(
    respx_mock: respx.MockRouter,
) -> None:
    """Transient 429 and 503 responses trigger retries until a 200 succeeds."""
    route = respx_mock.get(f"{BASE_URL}/subscribers", params={"page": "1"}).mock(
        side_effect=[
            httpx.Response(429, text="rate limited"),
            httpx.Response(503, text="service unavailable"),
            httpx.Response(
                200,
                json=_make_page_payload(page=1, total_pages=1, account_id="ACC-OK"),
            ),
        ]
    )

    async with SubscriberAPIClient(_fast_retry_config()) as client:
        page = await client.fetch_page(1)

    assert page.subscribers[0].account_id == "ACC-OK"
    assert route.call_count == 3


async def test_fetch_page_retries_timeout_then_succeeds(
    respx_mock: respx.MockRouter,
) -> None:
    """Network timeouts are retried up to http_max_retries."""
    route = respx_mock.get(f"{BASE_URL}/subscribers", params={"page": "1"}).mock(
        side_effect=[
            httpx.ReadTimeout("timed out"),
            httpx.Response(
                200,
                json=_make_page_payload(page=1, total_pages=1, account_id="ACC-OK"),
            ),
        ]
    )

    async with SubscriberAPIClient(_fast_retry_config()) as client:
        page = await client.fetch_page(1)

    assert page.subscribers[0].account_id == "ACC-OK"
    assert route.call_count == 2


async def test_fetch_page_raises_transient_error_when_retries_exhausted(
    respx_mock: respx.MockRouter,
) -> None:
    """Persistent 5xx exhausts retries and raises TransientAPIError."""
    route = respx_mock.get(f"{BASE_URL}/subscribers", params={"page": "1"}).mock(
        return_value=httpx.Response(500, text="server error")
    )

    async with SubscriberAPIClient(_fast_retry_config(http_max_retries=3)) as client:
        with pytest.raises(TransientAPIError, match="HTTP 500"):
            await client.fetch_page(1)

    assert route.call_count == 3


@pytest.mark.parametrize("status_code", [401, 403, 404])
async def test_fetch_page_fails_fast_on_permanent_4xx_errors(
    respx_mock: respx.MockRouter,
    status_code: int,
) -> None:
    """Permanent 4xx responses (401/403/404) do not burn retries."""
    route = respx_mock.get(f"{BASE_URL}/subscribers", params={"page": "1"}).mock(
        return_value=httpx.Response(status_code, text="client error")
    )

    async with SubscriberAPIClient(_fast_retry_config(http_max_retries=3)) as client:
        with pytest.raises(PermanentAPIError, match=f"HTTP {status_code}"):
            await client.fetch_page(1)

    assert route.call_count == 1


async def test_client_refreshes_oauth2_token_reactively_on_401(
    respx_mock: respx.MockRouter,
) -> None:
    """When upstream returns 401, OAuth2 client forces one refresh and retries."""
    token_route = respx_mock.post(TOKEN_URL).mock(
        side_effect=[
            httpx.Response(200, json={"access_token": "stale-tok", "expires_in": 300}),
            httpx.Response(200, json={"access_token": "fresh-tok", "expires_in": 300}),
        ]
    )
    sub_route = respx_mock.get(f"{BASE_URL}/subscribers", params={"page": "1"}).mock(
        side_effect=[
            httpx.Response(401, text="token revoked"),
            httpx.Response(
                200,
                json=_make_page_payload(page=1, total_pages=1, account_id="ACC-OAUTH"),
            ),
        ]
    )
    cfg = _fast_retry_config(
        api_key=None,
        oauth_token_url=TOKEN_URL,
        oauth_client_id="svc-id",
        oauth_client_secret=SecretStr("svc-secret"),
    )

    async with SubscriberAPIClient(cfg) as client:
        page = await client.fetch_page(1)

    assert page.subscribers[0].account_id == "ACC-OAUTH"
    assert token_route.call_count == 2
    assert sub_route.call_count == 2
    assert sub_route.calls[0].request.headers["authorization"] == "Bearer stale-tok"
    assert sub_route.calls[1].request.headers["authorization"] == "Bearer fresh-tok"


async def test_client_maps_oauth2_token_failure_to_permanent_error(
    respx_mock: respx.MockRouter,
) -> None:
    """OAuth2 token acquisition failure raises PermanentAPIError without retrying."""
    token_route = respx_mock.post(TOKEN_URL).mock(
        return_value=httpx.Response(500, text="auth outage")
    )
    cfg = _fast_retry_config(
        api_key=None,
        oauth_token_url=TOKEN_URL,
        oauth_client_id="svc-id",
        oauth_client_secret=SecretStr("svc-secret"),
    )

    async with SubscriberAPIClient(cfg) as client:
        with pytest.raises(PermanentAPIError, match="Failed to obtain OAuth2 token"):
            await client.fetch_page(1)

    assert token_route.call_count == 1


async def test_fetch_all_subscribers_with_dlq_quarantines_bad_rows_across_pages(
    respx_mock: respx.MockRouter,
) -> None:
    """Malformed rows on page 2 are dead-lettered without failing valid pages."""
    page_1 = _make_page_payload(page=1, total_pages=2, account_id="ACC-OK-1")
    page_2 = _make_page_payload(page=2, total_pages=2, account_id="ACC-OK-2")
    page_2["subscribers"].append(
        {
            "account_id": "ACC-BAD-2",
            "customer_name": "PII Leak Check",
            "email": "leak@example.com",
            "plan_tier": "Magenta Max",
            "monthly_arpu": 80.0,
            "tenure_months": -10,
            "support_tickets_30d": 1,
            "dropped_call_rate": 0.02,
            "autopay_enabled": True,
            "promo_expiring_days": 30,
        }
    )

    respx_mock.get(f"{BASE_URL}/subscribers", params={"page": "1"}).mock(
        return_value=httpx.Response(200, json=page_1)
    )
    respx_mock.get(f"{BASE_URL}/subscribers", params={"page": "2"}).mock(
        return_value=httpx.Response(200, json=page_2)
    )

    async with SubscriberAPIClient(_fast_retry_config()) as client:
        batch = await client.fetch_all_subscribers_with_dlq(request_id="req-up-1")

    assert [r.account_id for r in batch.valid_records] == ["ACC-OK-1", "ACC-OK-2"]
    assert len(batch.dead_letters) == 1
    dlq = batch.dead_letters[0]
    assert dlq.account_id == "ACC-BAD-2"
    assert dlq.page_number == 2
    assert dlq.request_id == "req-up-1"
    assert "leak@example.com" not in dlq.model_dump_json()


async def test_fetch_page_with_dlq_fails_fast_on_corrupt_envelope(
    respx_mock: respx.MockRouter,
) -> None:
    """Corrupt page envelope raises PermanentAPIError without burning retries."""
    route = respx_mock.get(f"{BASE_URL}/subscribers", params={"page": "1"}).mock(
        return_value=httpx.Response(200, json={"page": 0, "subscribers": []})
    )

    async with SubscriberAPIClient(_fast_retry_config(http_max_retries=3)) as client:
        with pytest.raises(PermanentAPIError, match="Corrupt upstream page envelope"):
            await client.fetch_page_with_dlq(1)

    assert route.call_count == 1
