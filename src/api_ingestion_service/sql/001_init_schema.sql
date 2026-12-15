-- Week 6–8: PostgreSQL + pgvector hybrid relational/vector & dead-letter schema
-- Idempotent DDL executed during application startup or manual psql setup.

CREATE EXTENSION IF NOT EXISTS vector;

-- 1. Churn ingestion run metadata (audit trail for every scored batch)
CREATE TABLE IF NOT EXISTS churn_runs (
    run_id BIGSERIAL PRIMARY KEY,
    source TEXT NOT NULL CHECK (source IN ('inline_batch', 'local_json', 'upstream_api')),
    generated_at TIMESTAMPTZ NOT NULL,
    total_processed INTEGER NOT NULL CHECK (total_processed >= 0),
    flagged_count INTEGER NOT NULL CHECK (flagged_count >= 0),
    parse_errors INTEGER NOT NULL CHECK (parse_errors >= 0),
    dead_letter_count INTEGER NOT NULL DEFAULT 0 CHECK (dead_letter_count >= 0),
    total_annual_rev_at_risk DOUBLE PRECISION NOT NULL CHECK (total_annual_rev_at_risk >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Idempotent forward-migration for databases initialized prior to Week 8
ALTER TABLE churn_runs
    ADD COLUMN IF NOT EXISTS dead_letter_count INTEGER NOT NULL DEFAULT 0
    CHECK (dead_letter_count >= 0);

CREATE INDEX IF NOT EXISTS idx_churn_runs_generated_at
    ON churn_runs (generated_at DESC, run_id DESC);

-- 2. Scored accounts persisted per run (PII-free by construction)
CREATE TABLE IF NOT EXISTS scored_accounts (
    id BIGSERIAL PRIMARY KEY,
    run_id BIGINT NOT NULL REFERENCES churn_runs (run_id) ON DELETE CASCADE,
    account_id TEXT NOT NULL,
    plan_tier TEXT NOT NULL,
    risk_score INTEGER NOT NULL CHECK (risk_score >= 0),
    risk_tier TEXT NOT NULL CHECK (risk_tier IN ('HIGH', 'MEDIUM', 'LOW')),
    annual_rev_at_risk DOUBLE PRECISION NOT NULL CHECK (annual_rev_at_risk >= 0),
    scored_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (run_id, account_id)
);

-- Composite index tuned for GET /v1/churn/flagged?risk_tier=... ordered by score DESC
CREATE INDEX IF NOT EXISTS idx_scored_accounts_run_tier_score
    ON scored_accounts (run_id, risk_tier, risk_score DESC, account_id ASC);

CREATE INDEX IF NOT EXISTS idx_scored_accounts_plan_tier
    ON scored_accounts (plan_tier);

-- 3. Hybrid knowledge table: relational filters + RBAC + full-text tsvector + pgvector
CREATE TABLE IF NOT EXISTS retention_knowledge (
    doc_id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    content TEXT NOT NULL,
    doc_type TEXT NOT NULL CHECK (doc_type IN ('playbook', 'promo_offer', 'incident_note', 'policy')),
    plan_tier TEXT,
    risk_tier TEXT CHECK (risk_tier IS NULL OR risk_tier IN ('HIGH', 'MEDIUM', 'LOW')),
    allowed_roles TEXT[] NOT NULL DEFAULT ARRAY['analyst', 'retention_agent', 'manager'],
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    embedding vector(128) NOT NULL,
    search_tsv TSVECTOR GENERATED ALWAYS AS (
        setweight(to_tsvector('english', coalesce(title, '')), 'A') ||
        setweight(to_tsvector('english', coalesce(content, '')), 'B')
    ) STORED,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Full-text lexical index (title weighted A, body weighted B)
CREATE INDEX IF NOT EXISTS idx_retention_knowledge_tsv
    ON retention_knowledge USING GIN (search_tsv);

-- RBAC permission array index for fast containment checks (allowed_roles @> ARRAY[role])
CREATE INDEX IF NOT EXISTS idx_retention_knowledge_roles
    ON retention_knowledge USING GIN (allowed_roles);

-- Relational filter + recency index
CREATE INDEX IF NOT EXISTS idx_retention_knowledge_filters
    ON retention_knowledge (plan_tier, risk_tier, created_at DESC);

-- HNSW cosine distance index for approximate nearest-neighbor vector search
CREATE INDEX IF NOT EXISTS idx_retention_knowledge_embedding_hnsw
    ON retention_knowledge USING hnsw (embedding vector_cosine_ops)
    WITH (m = 16, ef_construction = 64);

-- 4. PII-scrubbed dead-letter queue for malformed subscriber records
CREATE TABLE IF NOT EXISTS dead_letter_records (
    dlq_id BIGSERIAL PRIMARY KEY,
    run_id BIGINT REFERENCES churn_runs (run_id) ON DELETE SET NULL,
    source TEXT NOT NULL CHECK (source IN ('inline_batch', 'local_json', 'upstream_api')),
    request_id TEXT,
    account_id TEXT,
    page_number INTEGER CHECK (page_number IS NULL OR page_number >= 1),
    record_index INTEGER NOT NULL CHECK (record_index >= 0),
    error_summary TEXT NOT NULL,
    validation_errors JSONB NOT NULL DEFAULT '[]'::jsonb,
    sanitized_payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'replayed', 'discarded')),
    occurred_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    resolved_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_dead_letter_records_status_occurred
    ON dead_letter_records (status, occurred_at DESC, dlq_id DESC);

CREATE INDEX IF NOT EXISTS idx_dead_letter_records_source_occurred
    ON dead_letter_records (source, occurred_at DESC, dlq_id DESC);

CREATE INDEX IF NOT EXISTS idx_dead_letter_records_request_id
    ON dead_letter_records (request_id)
    WHERE request_id IS NOT NULL;
