"""Live PostgreSQL + pgvector integration tests.

These tests execute real SQL DDL, HNSW vector search, tsvector full-text search,
RBAC pre-filtering, and churn run persistence against a running pgvector instance.
Set ``TEST_DATABASE_URL`` (for example, pointing to ``docker compose up -d db``)
to run them; otherwise they are skipped cleanly in offline unit-test runs.
"""

import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest
from pydantic import SecretStr

from api_ingestion_service.api import create_app
from api_ingestion_service.config import PipelineConfig
from api_ingestion_service.db import DatabaseManager

TEST_DATABASE_URL = os.environ.get("TEST_DATABASE_URL")
API_KEY = "integration-test-key"
AUTH_HEADERS = {"X-API-Key": API_KEY}

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        not TEST_DATABASE_URL,
        reason="Set TEST_DATABASE_URL to run live PostgreSQL + pgvector tests",
    ),
]


def _integration_config() -> PipelineConfig:
    assert TEST_DATABASE_URL is not None
    return PipelineConfig(
        _env_file=None,  # type: ignore[call-arg]
        service_api_key=SecretStr(API_KEY),
        database_url=SecretStr(TEST_DATABASE_URL),
        db_pool_min_size=1,
        db_pool_max_size=4,
    )


@asynccontextmanager
async def _live_api_client() -> AsyncIterator[httpx.AsyncClient]:
    app = create_app(config_override=_integration_config())
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport,
            base_url="http://testserver",
        ) as client:
            yield client


@pytest.fixture(autouse=True)
async def _clean_tables() -> AsyncIterator[None]:
    """Bootstrap schema and truncate all tables before each integration test."""
    assert TEST_DATABASE_URL is not None
    async with DatabaseManager(TEST_DATABASE_URL, min_size=1, max_size=2) as db:
        async with db.connection() as conn:
            async with conn.transaction():
                await conn.execute(
                    """
                    TRUNCATE TABLE
                        dead_letter_records,
                        scored_accounts,
                        churn_runs,
                        retention_knowledge
                    RESTART IDENTITY CASCADE;
                    """
                )
    yield


def _sample_knowledge_docs() -> list[dict[str, Any]]:
    return [
        {
            "doc_id": "PB-MM-DROPPED",
            "title": "Magenta Max Dropped Call Save Playbook",
            "content": (
                "For high-risk Magenta Max subscribers reporting dropped calls "
                "or 5G signal loss, offer promo code SAVE20 ($20/mo loyalty "
                "credit for 12 months) and schedule a network ticket."
            ),
            "doc_type": "playbook",
            "plan_tier": "Magenta Max",
            "risk_tier": "HIGH",
            "allowed_roles": ["analyst", "retention_agent", "manager"],
            "metadata": {"promo_code": "SAVE20", "owner": "consumer-retention"},
        },
        {
            "doc_id": "OFFER-GO5G-PROMO",
            "title": "Go5G Plus Expiring Promotion Renewal Offer",
            "content": (
                "When a Go5G Plus subscriber has a promotional discount expiring "
                "within 14 days, proactively offer autopay migration plus a "
                "6-month rate-lock renewal credit."
            ),
            "doc_type": "promo_offer",
            "plan_tier": "Go5G Plus",
            "risk_tier": "MEDIUM",
            "allowed_roles": ["analyst", "retention_agent", "manager"],
            "metadata": {"promo_code": "LOCK6M"},
        },
        {
            "doc_id": "POL-UNIVERSAL-AUTOPAY",
            "title": "Universal Autopay Billing Retention Policy",
            "content": (
                "Subscribers across all plan tiers who disable autopay face "
                "elevated involuntary churn. Agents may waive one late fee "
                "when re-enrolling the account in autopay."
            ),
            "doc_type": "policy",
            "plan_tier": None,
            "risk_tier": None,
            "allowed_roles": ["analyst", "retention_agent", "manager"],
            "metadata": {"scope": "universal"},
        },
        {
            "doc_id": "POL-EXEC-ESCALATION",
            "title": "Executive Retention Escalation & Legal Hold",
            "content": (
                "Manager-only protocol for dropped call executive complaints, "
                "FCC escalations, and custom $150 account buyout credits."
            ),
            "doc_type": "policy",
            "plan_tier": "Magenta Max",
            "risk_tier": "HIGH",
            "allowed_roles": ["manager", "admin"],
            "metadata": {"confidential": True},
        },
        {
            "doc_id": "INC-ESS-ROAMING",
            "title": "Essentials International Roaming Billing Incident",
            "content": (
                "Known roaming invoice discrepancy for Essentials subscribers "
                "traveling in Europe; apply automatic roaming credit adjustment."
            ),
            "doc_type": "incident_note",
            "plan_tier": "Essentials",
            "risk_tier": "LOW",
            "allowed_roles": ["analyst", "retention_agent", "manager"],
            "metadata": {"incident_id": "INC-2026-441"},
        },
    ]


async def test_churn_persistence_survives_app_restart_and_filters_in_sql() -> None:
    """Scored churn batches persist in Postgres and paginate/filter across restarts."""
    subscribers = [
        {
            "account_id": "ACC-MM-HIGH",
            "customer_name": "PII Should Strip",
            "plan_tier": "Magenta Max",
            "monthly_arpu": 85.0,
            "tenure_months": 3,
            "support_tickets_30d": 5,
            "dropped_call_rate": 0.11,
            "autopay_enabled": False,
            "promo_expiring_days": 4,
        },
        {
            "account_id": "ACC-GO5G-MED",
            "plan_tier": "Go5G Plus",
            "monthly_arpu": 95.0,
            "tenure_months": 8,
            "support_tickets_30d": 2,
            "dropped_call_rate": 0.01,
            "autopay_enabled": True,
            "promo_expiring_days": 10,
        },
        {
            "account_id": "ACC-ESS-LOW",
            "plan_tier": "Essentials",
            "monthly_arpu": 60.0,
            "tenure_months": 36,
            "support_tickets_30d": 0,
            "dropped_call_rate": 0.01,
            "autopay_enabled": True,
            "promo_expiring_days": 120,
        },
    ]

    # Instance 1: verify /healthz DB readiness and persist a scored batch
    async with _live_api_client() as client_1:
        health = await client_1.get("/healthz")
        assert health.status_code == 200
        assert health.json()["database_configured"] is True
        assert health.json()["database_healthy"] is True

        scored = await client_1.post(
            "/v1/churn/score",
            headers=AUTH_HEADERS,
            json={"subscribers": subscribers},
        )
        assert scored.status_code == 200
        assert scored.json()["flagged_count"] == 2

    # Instance 2 (fresh app, empty in-memory state): reads persisted rows from Postgres
    async with _live_api_client() as client_2:
        all_flagged = await client_2.get("/v1/churn/flagged", headers=AUTH_HEADERS)
        assert all_flagged.status_code == 200
        body = all_flagged.json()
        assert body["total_items"] == 2
        assert [item["account_id"] for item in body["items"]] == [
            "ACC-MM-HIGH",
            "ACC-GO5G-MED",
        ]

        go5g_only = await client_2.get(
            "/v1/churn/flagged",
            headers=AUTH_HEADERS,
            params={"plan_tier": "Go5G Plus", "risk_tier": "MEDIUM"},
        )
        assert go5g_only.status_code == 200
        assert [item["account_id"] for item in go5g_only.json()["items"]] == [
            "ACC-GO5G-MED"
        ]


async def test_hybrid_search_rrf_rbac_and_relational_metadata_filters() -> None:
    """Hybrid search enforces RBAC pre-filtering, metadata filters, and RRF ranking."""
    async with _live_api_client() as client:
        upsert = await client.post(
            "/v1/knowledge/documents",
            headers=AUTH_HEADERS,
            json={"documents": _sample_knowledge_docs()},
        )
        assert upsert.status_code == 200
        assert upsert.json()["upserted_count"] == 5

        # Idempotent re-upsert updates existing row without duplicating doc_id
        reupsert = await client.post(
            "/v1/knowledge/documents",
            headers=AUTH_HEADERS,
            json={"documents": [_sample_knowledge_docs()[0]]},
        )
        assert reupsert.status_code == 200
        assert reupsert.json()["doc_ids"] == ["PB-MM-DROPPED"]

        # 1. Hybrid FTS + pgvector RRF ranking for exact promo + semantic dropped calls
        hybrid = await client.post(
            "/v1/knowledge/search",
            headers=AUTH_HEADERS,
            json={
                "query": "Magenta Max dropped calls retention SAVE20",
                "caller_role": "analyst",
                "limit": 5,
            },
        )
        assert hybrid.status_code == 200
        hits = hybrid.json()["results"]
        assert hits[0]["doc_id"] == "PB-MM-DROPPED"
        assert hits[0]["fts_score"] > 0.0
        assert hits[0]["fts_rank"] == 1
        assert hits[0]["cosine_similarity"] > 0.0
        assert hits[0]["vec_rank"] == 1
        assert hits[0]["rrf_score"] > 0.0

        # 2. RBAC pre-filtering: analyst CANNOT see manager-only escalation doc
        analyst_ids = {hit["doc_id"] for hit in hits}
        assert "POL-EXEC-ESCALATION" not in analyst_ids

        # Manager CAN retrieve the confidential executive escalation doc
        manager_search = await client.post(
            "/v1/knowledge/search",
            headers=AUTH_HEADERS,
            json={
                "query": "FCC executive escalation buyout credit",
                "caller_role": "manager",
                "plan_tier": "Magenta Max",
                "risk_tier": "HIGH",
            },
        )
        assert manager_search.status_code == 200
        manager_hits = manager_search.json()["results"]
        assert manager_hits[0]["doc_id"] == "POL-EXEC-ESCALATION"

        # 3. Relational metadata + wildcard matching: Go5G Plus returns Go5G + universal
        go5g_search = await client.post(
            "/v1/knowledge/search",
            headers=AUTH_HEADERS,
            json={
                "query": "autopay promo credit",
                "caller_role": "retention_agent",
                "plan_tier": "Go5G Plus",
                "limit": 10,
            },
        )
        assert go5g_search.status_code == 200
        go5g_ids = {hit["doc_id"] for hit in go5g_search.json()["results"]}
        assert go5g_ids == {"OFFER-GO5G-PROMO", "POL-UNIVERSAL-AUTOPAY"}

        # 4. Timestamp filter (created_after in the future yields 0 rows)
        future_ts = (datetime.now(UTC) + timedelta(hours=1)).isoformat()
        future_search = await client.post(
            "/v1/knowledge/search",
            headers=AUTH_HEADERS,
            json={
                "query": "Magenta Max",
                "caller_role": "analyst",
                "created_after": future_ts,
            },
        )
        assert future_search.status_code == 200
        assert future_search.json()["total_results"] == 0

        # 5. Stop-word / punctuation-only query does not fail websearch_to_tsquery
        stopword_search = await client.post(
            "/v1/knowledge/search",
            headers=AUTH_HEADERS,
            json={
                "query": "the and or ???",
                "caller_role": "analyst",
                "limit": 2,
            },
        )
        assert stopword_search.status_code == 200
        sw_hits = stopword_search.json()["results"]
        assert len(sw_hits) == 2
        assert all(
            hit["fts_rank"] is None and hit["fts_score"] == 0.0 for hit in sw_hits
        )
        assert all(hit["vec_rank"] is not None for hit in sw_hits)


async def test_dead_letter_persistence_and_readiness_survive_app_restart() -> None:
    """Dead-letter rows persist with run_id FK, zero PII, and triage state."""
    mixed_subscribers = [
        {
            "account_id": "ACC-GOOD-PG",
            "customer_name": "Valid Customer",
            "email": "valid@example.com",
            "plan_tier": "Magenta Max",
            "monthly_arpu": 90.0,
            "tenure_months": 3,
            "support_tickets_30d": 5,
            "dropped_call_rate": 0.09,
            "autopay_enabled": False,
            "promo_expiring_days": 5,
        },
        {
            "account_id": "ACC-BAD-PG",
            "customer_name": "Secret Person",
            "email": "secret.person@example.com",
            "ssn": "000-11-2222",
            "plan_tier": "Go5G Plus",
            "monthly_arpu": 75.0,
            "tenure_months": -12,
            "support_tickets_30d": 1,
            "dropped_call_rate": 1.4,
            "autopay_enabled": True,
            "promo_expiring_days": 30,
        },
    ]

    # Instance 1: verify /readyz DB readiness and persist mixed batch atomically
    async with _live_api_client() as client_1:
        ready = await client_1.get("/readyz")
        assert ready.status_code == 200
        assert ready.json()["status"] == "ready"
        assert ready.json()["database_configured"] is True
        assert ready.json()["database_healthy"] is True

        scored = await client_1.post(
            "/v1/churn/score",
            headers={**AUTH_HEADERS, "X-Request-ID": "pg-dlq-trace-001"},
            json={"subscribers": mixed_subscribers},
        )
        assert scored.status_code == 200
        assert scored.json()["total_processed"] == 1
        assert scored.json()["flagged_count"] == 1
        assert scored.json()["dead_letter_count"] == 1

    # Instance 2: fresh app reads persisted DLQ row from Postgres and triages it
    async with _live_api_client() as client_2:
        listed = await client_2.get(
            "/v1/dead-letters",
            headers=AUTH_HEADERS,
            params={"status": "pending", "source": "inline_batch"},
        )
        assert listed.status_code == 200
        body = listed.json()
        assert body["total_items"] == 1
        record = body["items"][0]
        assert record["account_id"] == "ACC-BAD-PG"
        assert record["run_id"] is not None
        assert record["request_id"] == "pg-dlq-trace-001"
        assert record["status"] == "pending"
        assert "secret.person@example.com" not in listed.text
        assert "000-11-2222" not in listed.text

        dlq_id = record["dlq_id"]
        resolved = await client_2.patch(
            f"/v1/dead-letters/{dlq_id}",
            headers=AUTH_HEADERS,
            json={"status": "replayed"},
        )
        assert resolved.status_code == 200
        assert resolved.json()["status"] == "replayed"
        assert resolved.json()["resolved_at"] is not None

        replayed_only = await client_2.get(
            "/v1/dead-letters",
            headers=AUTH_HEADERS,
            params={"status": "replayed"},
        )
        assert replayed_only.json()["total_items"] == 1
