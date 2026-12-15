"""Unit tests for PostgreSQL schema loading, URL redaction, and pool guards."""

import pytest

from api_ingestion_service.db import (
    DatabaseManager,
    load_schema_sql,
    redact_database_url,
)


def test_redact_database_url_masks_credentials() -> None:
    """Database credentials never appear in formatted log URLs."""
    redacted = redact_database_url(
        "postgresql://ingestion:supersecret123@db.internal:5432/churn_db"
    )
    assert redacted == "postgresql://db.internal:5432/churn_db"
    assert "supersecret123" not in redacted
    assert "ingestion" not in redacted


def test_load_schema_sql_contains_pgvector_and_hybrid_indexes() -> None:
    """Packaged SQL DDL defines vector extension, tables, GIN, and HNSW indexes."""
    ddl = load_schema_sql()
    for expected in (
        "CREATE EXTENSION IF NOT EXISTS vector",
        "CREATE TABLE IF NOT EXISTS churn_runs",
        "ADD COLUMN IF NOT EXISTS dead_letter_count",
        "CREATE TABLE IF NOT EXISTS scored_accounts",
        "CREATE TABLE IF NOT EXISTS retention_knowledge",
        "CREATE TABLE IF NOT EXISTS dead_letter_records",
        "idx_dead_letter_records_status_occurred",
        "search_tsv TSVECTOR GENERATED ALWAYS AS",
        "USING GIN (search_tsv)",
        "USING GIN (allowed_roles)",
        "USING hnsw (embedding vector_cosine_ops)",
    ):
        assert expected in ddl


async def test_database_manager_guards_closed_state() -> None:
    """Calling connection() before open() raises RuntimeError; ping() returns False."""
    db = DatabaseManager("postgresql://user:pass@localhost:5432/churn_db")
    assert db.is_open is False
    assert await db.ping() is False

    with pytest.raises(RuntimeError, match="pool is not open"):
        async with db.connection():
            pass
