"""FastAPI integration tests using in-memory ASGITransport and respx."""

import asyncio
import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import httpx
import pytest
import respx
from pydantic import SecretStr

from api_ingestion_service.api import ShutdownState, create_app
from api_ingestion_service.config import PipelineConfig

BASE_URL = "https://api.example.com"
API_KEY = "test-service-key"
AUTH_HEADERS = {"X-API-Key": API_KEY}


@asynccontextmanager
async def _test_client(
    config: PipelineConfig,
) -> AsyncIterator[httpx.AsyncClient]:
    """Create an async HTTP client wired to create_app() with active lifespan."""
    app = create_app(config_override=config)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport,
            base_url="http://testserver",
        ) as client:
            yield client


def _make_config(**overrides: Any) -> PipelineConfig:
    """Build an isolated PipelineConfig with fast retry bounds for API tests."""
    defaults: dict[str, Any] = {
        "_env_file": None,
        "service_api_key": SecretStr(API_KEY),
        "http_max_retries": 2,
        "http_backoff_min_seconds": 0.001,
        "http_backoff_max_seconds": 0.002,
    }
    defaults.update(overrides)
    return PipelineConfig(**defaults)


def _raw_subscriber(account_id: str, **overrides: Any) -> dict[str, Any]:
    """Build a raw subscriber JSON dict including PII fields."""
    base: dict[str, Any] = {
        "account_id": account_id,
        "customer_name": "Jordan Patel",
        "email": "j.patel@example.com",
        "phone": "206-555-0142",
        "plan_tier": "Magenta Max",
        "monthly_arpu": 100.0,
        "tenure_months": 3,  # +30
        "support_tickets_30d": 4,  # +35
        "dropped_call_rate": 0.08,  # +20 -> 85 (HIGH)
        "autopay_enabled": True,
        "promo_expiring_days": 90,
    }
    base.update(overrides)
    return base


async def test_healthz_is_public_and_reports_upstream_mode() -> None:
    """GET /healthz returns 200 without auth and reflects upstream_configured."""
    async with _test_client(_make_config()) as client:
        resp = await client.get("/healthz")
    assert resp.status_code == 200
    assert resp.json() == {
        "status": "ok",
        "service": "api-ingestion-service",
        "upstream_configured": False,
        "database_configured": False,
        "database_healthy": None,
    }

    async with _test_client(_make_config(api_base_url=BASE_URL)) as client:
        resp = await client.get("/healthz")
    assert resp.status_code == 200
    assert resp.json()["upstream_configured"] is True


@pytest.mark.parametrize(
    ("method", "path", "body"),
    [
        ("POST", "/v1/churn/score", {"subscribers": [_raw_subscriber("ACC-1")]}),
        ("POST", "/v1/churn/ingest", {}),
        ("GET", "/v1/churn/flagged", None),
        ("GET", "/v1/dead-letters", None),
        ("PATCH", "/v1/dead-letters/1", {"status": "discarded"}),
        (
            "POST",
            "/v1/knowledge/documents",
            {
                "documents": [
                    {
                        "doc_id": "DOC-1",
                        "title": "Save Offer",
                        "content": "Offer 20% discount for high-risk accounts.",
                        "doc_type": "playbook",
                    }
                ]
            },
        ),
        ("POST", "/v1/knowledge/search", {"query": "retention save offer"}),
    ],
)
async def test_protected_routes_require_valid_api_key(
    method: str,
    path: str,
    body: dict[str, Any] | None,
) -> None:
    """Protected routes return 401 when X-API-Key is missing or invalid."""
    async with _test_client(_make_config()) as client:
        missing = await client.request(method, path, json=body)
        wrong = await client.request(
            method,
            path,
            json=body,
            headers={"X-API-Key": "wrong-key"},
        )

    assert missing.status_code == 401
    assert wrong.status_code == 401


async def test_protected_routes_fail_closed_503_when_service_key_unconfigured() -> None:
    """Service returns 503 when INGESTION_SERVICE_API_KEY is unset."""
    async with _test_client(_make_config(service_api_key=None)) as client:
        resp = await client.get("/v1/churn/flagged", headers=AUTH_HEADERS)
    assert resp.status_code == 503


async def test_score_endpoint_strips_pii_scores_batch_and_rejects_typos() -> None:
    """POST /v1/churn/score strips PII, returns ChurnSummary, and 422s typos."""
    async with _test_client(_make_config()) as client:
        ok = await client.post(
            "/v1/churn/score",
            headers=AUTH_HEADERS,
            json={"subscribers": [_raw_subscriber("ACC-HIGH")]},
        )
        typo = await client.post(
            "/v1/churn/score",
            headers=AUTH_HEADERS,
            json={
                "subscribers": [_raw_subscriber("ACC-HIGH")],
                "unknown_field": True,
            },
        )
        empty = await client.post(
            "/v1/churn/score",
            headers=AUTH_HEADERS,
            json={"subscribers": []},
        )

    assert ok.status_code == 200
    body = ok.json()
    assert body["total_processed"] == 1
    assert body["flagged_count"] == 1
    assert body["flagged_accounts"][0]["account_id"] == "ACC-HIGH"
    assert "j.patel@example.com" not in ok.text
    assert typo.status_code == 422
    assert empty.status_code == 422


async def test_ingest_local_fallback_and_report_persistence(tmp_path: Path) -> None:
    """POST /v1/churn/ingest reads local JSON fallback and optionally persists."""
    input_file = tmp_path / "subscribers.json"
    output_file = tmp_path / "out" / "report.json"
    input_file.write_text(
        json.dumps(
            {
                "page": 1,
                "total_pages": 1,
                "fetched_at": "2026-12-03T18:00:00Z",
                "subscribers": [_raw_subscriber("ACC-LOCAL")],
            }
        ),
        encoding="utf-8",
    )

    cfg = _make_config(input_path=input_file, output_path=output_file)
    async with _test_client(cfg) as client:
        resp = await client.post(
            "/v1/churn/ingest",
            headers=AUTH_HEADERS,
            json={"persist_report": True},
        )

    assert resp.status_code == 200
    assert resp.json()["flagged_accounts"][0]["account_id"] == "ACC-LOCAL"
    assert output_file.exists()


async def test_ingest_local_fallback_error_status_mapping(tmp_path: Path) -> None:
    """Missing local file returns 503; schema-invalid local file returns 502."""
    missing_cfg = _make_config(input_path=tmp_path / "missing.json")
    async with _test_client(missing_cfg) as client:
        missing_resp = await client.post("/v1/churn/ingest", headers=AUTH_HEADERS)
    assert missing_resp.status_code == 503

    bad_file = tmp_path / "bad.json"
    bad_file.write_text('{"page": 0, "subscribers": []}', encoding="utf-8")
    bad_cfg = _make_config(input_path=bad_file)
    async with _test_client(bad_cfg) as client:
        bad_resp = await client.post("/v1/churn/ingest", headers=AUTH_HEADERS)
    assert bad_resp.status_code == 502


async def test_ingest_upstream_success_and_error_mapping(
    respx_mock: respx.MockRouter,
) -> None:
    """Upstream 200 succeeds; upstream 401 maps to 502; upstream 503 maps to 503."""
    cfg = _make_config(
        api_base_url=BASE_URL,
        api_key=SecretStr("upstream-secret"),
    )

    respx_mock.get(f"{BASE_URL}/subscribers", params={"page": "1"}).mock(
        return_value=httpx.Response(
            200,
            json={
                "page": 1,
                "total_pages": 1,
                "fetched_at": "2026-12-03T18:00:00Z",
                "subscribers": [_raw_subscriber("ACC-UPSTREAM")],
            },
        )
    )
    async with _test_client(cfg) as client:
        ok = await client.post("/v1/churn/ingest", headers=AUTH_HEADERS)
    assert ok.status_code == 200
    assert ok.json()["flagged_accounts"][0]["account_id"] == "ACC-UPSTREAM"

    respx_mock.get(f"{BASE_URL}/subscribers", params={"page": "1"}).mock(
        return_value=httpx.Response(401, text="bad upstream secret")
    )
    async with _test_client(cfg) as client:
        bad_gateway = await client.post("/v1/churn/ingest", headers=AUTH_HEADERS)
    assert bad_gateway.status_code == 502
    assert "upstream-secret" not in bad_gateway.text

    respx_mock.get(f"{BASE_URL}/subscribers", params={"page": "1"}).mock(
        return_value=httpx.Response(503, text="overloaded")
    )
    async with _test_client(cfg) as client:
        unavailable = await client.post("/v1/churn/ingest", headers=AUTH_HEADERS)
    assert unavailable.status_code == 503


async def test_flagged_accounts_pagination_filtering_and_validation() -> None:
    """GET /v1/churn/flagged handles empty state, pagination, tier filter, and 422."""
    high_1 = _raw_subscriber("ACC-H1", promo_expiring_days=5)  # score 100 (HIGH)
    high_2 = _raw_subscriber("ACC-H2")  # score 85 (HIGH)
    medium_1 = _raw_subscriber(
        "ACC-M1",
        tenure_months=8,  # +15
        support_tickets_30d=2,  # +15
        dropped_call_rate=0.01,  # +0
        promo_expiring_days=10,  # +15 -> 45 (MEDIUM)
    )
    low_1 = _raw_subscriber(
        "ACC-L1",
        tenure_months=30,
        support_tickets_30d=0,
        dropped_call_rate=0.01,
    )

    async with _test_client(_make_config()) as client:
        before = await client.get("/v1/churn/flagged", headers=AUTH_HEADERS)
        assert before.status_code == 200
        assert before.json()["total_items"] == 0
        assert before.json()["generated_at"] is None

        scored = await client.post(
            "/v1/churn/score",
            headers=AUTH_HEADERS,
            json={"subscribers": [low_1, medium_1, high_2, high_1]},
        )
        assert scored.status_code == 200

        page_1 = await client.get(
            "/v1/churn/flagged",
            headers=AUTH_HEADERS,
            params={"page": 1, "page_size": 2},
        )
        assert page_1.status_code == 200
        p1 = page_1.json()
        assert p1["total_items"] == 3
        assert p1["total_pages"] == 2
        assert p1["has_next"] is True
        assert [i["account_id"] for i in p1["items"]] == ["ACC-H1", "ACC-H2"]

        page_2 = await client.get(
            "/v1/churn/flagged",
            headers=AUTH_HEADERS,
            params={"page": 2, "page_size": 2},
        )
        p2 = page_2.json()
        assert p2["has_next"] is False
        assert [i["account_id"] for i in p2["items"]] == ["ACC-M1"]

        med_only = await client.get(
            "/v1/churn/flagged",
            headers=AUTH_HEADERS,
            params={"risk_tier": "MEDIUM"},
        )
        assert [i["account_id"] for i in med_only.json()["items"]] == ["ACC-M1"]

        plan_only = await client.get(
            "/v1/churn/flagged",
            headers=AUTH_HEADERS,
            params={"plan_tier": "Magenta Max"},
        )
        assert plan_only.json()["total_items"] == 3

        no_plan_match = await client.get(
            "/v1/churn/flagged",
            headers=AUTH_HEADERS,
            params={"plan_tier": "Essentials"},
        )
        assert no_plan_match.json()["total_items"] == 0

        bad_tier = await client.get(
            "/v1/churn/flagged",
            headers=AUTH_HEADERS,
            params={"risk_tier": "LOW"},
        )
        bad_page = await client.get(
            "/v1/churn/flagged",
            headers=AUTH_HEADERS,
            params={"page": 0},
        )
        assert bad_tier.status_code == 422
        assert bad_page.status_code == 422


async def test_knowledge_routes_return_503_when_database_unconfigured() -> None:
    """Knowledge upsert and hybrid search fail cleanly with 503 without a DB."""
    async with _test_client(_make_config()) as client:
        upsert = await client.post(
            "/v1/knowledge/documents",
            headers=AUTH_HEADERS,
            json={
                "documents": [
                    {
                        "doc_id": "DOC-1",
                        "title": "Magenta Max Save Playbook",
                        "content": "Offer 12-month loyalty credit for dropped calls.",
                        "doc_type": "playbook",
                    }
                ]
            },
        )
        search = await client.post(
            "/v1/knowledge/search",
            headers=AUTH_HEADERS,
            json={"query": "dropped calls loyalty credit"},
        )

    assert upsert.status_code == 503
    assert search.status_code == 503


async def test_openapi_schema_exposes_all_nine_routes() -> None:
    """OpenAPI schema documents all expected system, churn, DLQ, and knowledge paths."""
    async with _test_client(_make_config()) as client:
        resp = await client.get("/openapi.json")
    assert resp.status_code == 200
    paths = set(resp.json()["paths"].keys())
    assert {
        "/healthz",
        "/readyz",
        "/v1/churn/score",
        "/v1/churn/ingest",
        "/v1/churn/flagged",
        "/v1/dead-letters",
        "/v1/dead-letters/{dlq_id}",
        "/v1/knowledge/documents",
        "/v1/knowledge/search",
    }.issubset(paths)


async def test_request_id_middleware_echoes_and_mints_correlation_headers(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Middleware returns X-Request-ID and emits structured JSON access logs."""
    cfg = _make_config(log_format="json")
    async with _test_client(cfg) as client:
        minted_resp = await client.get("/healthz")
        echoed_resp = await client.get(
            "/v1/churn/flagged",
            headers={**AUTH_HEADERS, "X-Request-ID": "trace-azure-001"},
        )

    assert len(minted_resp.headers["X-Request-ID"]) == 32
    assert echoed_resp.status_code == 200
    assert echoed_resp.headers["X-Request-ID"] == "trace-azure-001"

    captured = capsys.readouterr()
    lines = [json.loads(line) for line in captured.out.splitlines() if line.strip()]
    access_events = [
        entry
        for entry in lines
        if entry.get("message") == "HTTP request completed"
        and entry.get("request_id") == "trace-azure-001"
    ]
    assert len(access_events) == 1
    assert access_events[0]["method"] == "GET"
    assert access_events[0]["path"] == "/v1/churn/flagged"
    assert access_events[0]["status_code"] == 200
    assert isinstance(access_events[0]["duration_ms"], float)
    # Inbound API key must never appear in stdout JSON logs
    assert API_KEY not in captured.out


async def test_readyz_reports_ready_unhealthy_db_and_shutting_down() -> None:
    """GET /readyz returns 200 ready, 503 when DB is down, and 503 when draining."""

    class _FailingDB:
        async def ping(self) -> bool:
            return False

    app = create_app(config_override=_make_config())
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport,
            base_url="http://testserver",
        ) as client:
            ready = await client.get("/readyz")
            assert ready.status_code == 200
            assert ready.json()["status"] == "ready"
            assert ready.json()["shutting_down"] is False

            # Simulate configured database failing its readiness ping
            app.state.config = _make_config(
                database_url=SecretStr("postgresql://user:pass@localhost:5432/churn")
            )
            app.state.db = _FailingDB()

            health_degraded = await client.get("/healthz")
            assert health_degraded.status_code == 200
            assert health_degraded.json()["status"] == "degraded"
            assert health_degraded.json()["database_healthy"] is False

            not_ready_db = await client.get("/readyz")
            assert not_ready_db.status_code == 503
            assert not_ready_db.json()["status"] == "not_ready"
            assert not_ready_db.json()["reason"] == "database_unavailable"

            # Simulate SIGTERM initiating graceful shutdown
            app.state.shutdown_state.begin_shutdown(reason="test_sigterm")
            not_ready_drain = await client.get("/readyz")
            assert not_ready_drain.status_code == 503
            assert not_ready_drain.json()["shutting_down"] is True
            assert not_ready_drain.json()["reason"] == "shutting_down"

            # New non-probe requests are rejected immediately with Retry-After
            rejected = await client.get("/v1/churn/flagged", headers=AUTH_HEADERS)
            assert rejected.status_code == 503
            assert rejected.headers["Retry-After"] == "5"
            assert rejected.headers["Connection"] == "close"
            assert "X-Request-ID" in rejected.headers


async def test_shutdown_state_waits_for_in_flight_drain_and_respects_timeout() -> None:
    """ShutdownState blocks until active requests finish or times out cleanly."""
    state = ShutdownState()
    assert await state.wait_for_drain(0.1) is True

    state.track_request_start()
    state.begin_shutdown(reason="sigterm")
    assert state.shutting_down is True
    assert state.in_flight_requests == 1

    async def _finish_work() -> None:
        await asyncio.sleep(0.02)
        state.track_request_end()

    finisher = asyncio.create_task(_finish_work())
    drained = await state.wait_for_drain(1.0)
    await finisher
    assert drained is True
    assert state.in_flight_requests == 0

    # Timeout case when work hangs beyond grace window
    hanging = ShutdownState()
    hanging.track_request_start()
    hanging.begin_shutdown(reason="sigterm")
    assert await hanging.wait_for_drain(0.02) is False


async def test_score_quarantines_malformed_records_and_supports_dlq_triage(
    tmp_path: Path,
) -> None:
    """POST /v1/churn/score quarantines bad rows to DLQ, JSONL, and triage API."""
    dlq_file = tmp_path / "dlq.jsonl"
    cfg = _make_config(dead_letter_path=dlq_file)

    valid_sub = _raw_subscriber("ACC-VALID")
    malformed_sub = {
        **_raw_subscriber("ACC-BAD"),
        "tenure_months": -5,
        "ssn": "123-45-6789",
    }

    async with _test_client(cfg) as client:
        # 1. Default quarantine_invalid=True scores valid rows and dead-letters bad rows
        resp = await client.post(
            "/v1/churn/score",
            headers={**AUTH_HEADERS, "X-Request-ID": "trace-dlq-score"},
            json={"subscribers": [valid_sub, malformed_sub]},
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["total_processed"] == 1
        assert body["flagged_count"] == 1
        assert body["dead_letter_count"] == 1
        assert body["flagged_accounts"][0]["account_id"] == "ACC-VALID"
        assert "123-45-6789" not in resp.text

        # 2. Strict mode (quarantine_invalid=False) fails fast with 422 and zero PII
        strict_resp = await client.post(
            "/v1/churn/score",
            headers=AUTH_HEADERS,
            json={
                "quarantine_invalid": False,
                "subscribers": [valid_sub, malformed_sub],
            },
        )
        assert strict_resp.status_code == 422
        assert "j.patel@example.com" not in strict_resp.text
        assert "123-45-6789" not in strict_resp.text

        # 3. Inspect DLQ via GET /v1/dead-letters
        listed = await client.get(
            "/v1/dead-letters",
            headers=AUTH_HEADERS,
            params={"status": "pending", "source": "inline_batch"},
        )
        assert listed.status_code == 200
        dlq_body = listed.json()
        assert dlq_body["total_items"] == 1
        item = dlq_body["items"][0]
        assert item["account_id"] == "ACC-BAD"
        assert item["request_id"] == "trace-dlq-score"
        assert item["status"] == "pending"
        assert "ssn" in item["sanitized_payload"]["_stripped_fields"]
        assert "123-45-6789" not in listed.text
        assert "j.patel@example.com" not in listed.text

        # 4. Triage DLQ item via PATCH /v1/dead-letters/{dlq_id}
        dlq_id = item["dlq_id"]
        patched = await client.patch(
            f"/v1/dead-letters/{dlq_id}",
            headers=AUTH_HEADERS,
            json={"status": "replayed"},
        )
        assert patched.status_code == 200
        assert patched.json()["status"] == "replayed"
        assert patched.json()["resolved_at"] is not None

        # Pending filter now returns 0 items
        pending_after = await client.get(
            "/v1/dead-letters",
            headers=AUTH_HEADERS,
            params={"status": "pending"},
        )
        assert pending_after.json()["total_items"] == 0

        # Missing dlq_id returns 404
        missing = await client.patch(
            "/v1/dead-letters/9999",
            headers=AUTH_HEADERS,
            json={"status": "discarded"},
        )
        assert missing.status_code == 404

    # Optional JSONL audit file was also written without PII
    assert dlq_file.exists()
    jsonl_text = dlq_file.read_text(encoding="utf-8")
    assert "ACC-BAD" in jsonl_text
    assert "123-45-6789" not in jsonl_text


async def test_ingest_quarantines_malformed_records_in_local_and_upstream_modes(
    tmp_path: Path,
    respx_mock: respx.MockRouter,
) -> None:
    """POST /v1/churn/ingest isolates bad subscriber records instead of aborting."""
    bad_row = {**_raw_subscriber("ACC-BAD-ROW"), "dropped_call_rate": 2.0}
    input_file = tmp_path / "mixed.json"
    input_file.write_text(
        json.dumps(
            {
                "page": 1,
                "total_pages": 1,
                "fetched_at": "2026-12-14T18:00:00Z",
                "subscribers": [_raw_subscriber("ACC-GOOD-LOCAL"), bad_row],
            }
        ),
        encoding="utf-8",
    )

    async with _test_client(_make_config(input_path=input_file)) as client:
        local_resp = await client.post("/v1/churn/ingest", headers=AUTH_HEADERS)
        assert local_resp.status_code == 200
        assert local_resp.json()["total_processed"] == 1
        assert local_resp.json()["dead_letter_count"] == 1

        dlq_local = await client.get(
            "/v1/dead-letters",
            headers=AUTH_HEADERS,
            params={"source": "local_json"},
        )
        assert dlq_local.json()["total_items"] == 1
        assert dlq_local.json()["items"][0]["account_id"] == "ACC-BAD-ROW"

    # Upstream mode with mixed valid + invalid subscriber
    respx_mock.get(f"{BASE_URL}/subscribers", params={"page": "1"}).mock(
        return_value=httpx.Response(
            200,
            json={
                "page": 1,
                "total_pages": 1,
                "fetched_at": "2026-12-14T18:00:00Z",
                "subscribers": [_raw_subscriber("ACC-GOOD-UP"), bad_row],
            },
        )
    )
    async with _test_client(_make_config(api_base_url=BASE_URL)) as client:
        up_resp = await client.post("/v1/churn/ingest", headers=AUTH_HEADERS)
        assert up_resp.status_code == 200
        assert up_resp.json()["total_processed"] == 1
        assert up_resp.json()["dead_letter_count"] == 1

        dlq_up = await client.get(
            "/v1/dead-letters",
            headers=AUTH_HEADERS,
            params={"source": "upstream_api"},
        )
        assert dlq_up.json()["total_items"] == 1
        assert dlq_up.json()["items"][0]["page_number"] == 1
