"""PostgreSQL + pgvector repositories for churn persistence and hybrid search."""

import logging
import math
from collections.abc import Sequence
from datetime import datetime
from typing import Any, cast

from pgvector import Vector
from psycopg.types.json import Jsonb

from api_ingestion_service.db import DatabaseManager
from api_ingestion_service.embeddings import EmbeddingProvider
from api_ingestion_service.models import (
    ChurnSummary,
    DeadLetterRecord,
    DeadLetterRecordResponse,
    DeadLetterStatus,
    FlaggedRiskTier,
    IngestionSource,
    KnowledgeDocType,
    KnowledgeDocumentInput,
    KnowledgeSearchRequest,
    KnowledgeSearchResult,
    PaginatedDeadLettersResponse,
    PaginatedFlaggedAccountsResponse,
    RiskTier,
    ScoredAccount,
    ValidationErrorDetail,
)

logger = logging.getLogger(__name__)

_INSERT_CHURN_RUN_SQL = """
INSERT INTO churn_runs (
    source,
    generated_at,
    total_processed,
    flagged_count,
    parse_errors,
    dead_letter_count,
    total_annual_rev_at_risk
)
VALUES (
    %(source)s,
    %(generated_at)s,
    %(total_processed)s,
    %(flagged_count)s,
    %(parse_errors)s,
    %(dead_letter_count)s,
    %(total_annual_rev_at_risk)s
)
RETURNING run_id;
"""

_INSERT_DEAD_LETTER_SQL = """
INSERT INTO dead_letter_records (
    run_id,
    source,
    request_id,
    account_id,
    page_number,
    record_index,
    error_summary,
    validation_errors,
    sanitized_payload,
    occurred_at
)
VALUES (
    %(run_id)s,
    %(source)s,
    %(request_id)s,
    %(account_id)s,
    %(page_number)s,
    %(record_index)s,
    %(error_summary)s,
    %(validation_errors)s,
    %(sanitized_payload)s,
    %(occurred_at)s
)
RETURNING dlq_id;
"""

_COUNT_DEAD_LETTERS_SQL = """
SELECT COUNT(*) AS total_items
FROM dead_letter_records
WHERE (%(status)s::text IS NULL OR status = %(status)s)
  AND (%(source)s::text IS NULL OR source = %(source)s);
"""

_LIST_DEAD_LETTERS_SQL = """
SELECT
    dlq_id,
    run_id,
    source,
    request_id,
    account_id,
    page_number,
    record_index,
    error_summary,
    validation_errors,
    sanitized_payload,
    status,
    occurred_at,
    resolved_at
FROM dead_letter_records
WHERE (%(status)s::text IS NULL OR status = %(status)s)
  AND (%(source)s::text IS NULL OR source = %(source)s)
ORDER BY occurred_at DESC, dlq_id DESC
LIMIT %(limit)s
OFFSET %(offset)s;
"""

_UPDATE_DEAD_LETTER_STATUS_SQL = """
UPDATE dead_letter_records
SET
    status = %(status)s,
    resolved_at = CASE
        WHEN %(status)s = 'pending' THEN NULL
        ELSE NOW()
    END
WHERE dlq_id = %(dlq_id)s
RETURNING
    dlq_id,
    run_id,
    source,
    request_id,
    account_id,
    page_number,
    record_index,
    error_summary,
    validation_errors,
    sanitized_payload,
    status,
    occurred_at,
    resolved_at;
"""

_INSERT_SCORED_ACCOUNT_SQL = """
INSERT INTO scored_accounts (
    run_id,
    account_id,
    plan_tier,
    risk_score,
    risk_tier,
    annual_rev_at_risk
)
VALUES (
    %(run_id)s,
    %(account_id)s,
    %(plan_tier)s,
    %(risk_score)s,
    %(risk_tier)s,
    %(annual_rev_at_risk)s
)
ON CONFLICT (run_id, account_id) DO UPDATE SET
    plan_tier = EXCLUDED.plan_tier,
    risk_score = EXCLUDED.risk_score,
    risk_tier = EXCLUDED.risk_tier,
    annual_rev_at_risk = EXCLUDED.annual_rev_at_risk;
"""

_LATEST_RUN_SQL = """
SELECT run_id, generated_at
FROM churn_runs
ORDER BY generated_at DESC, run_id DESC
LIMIT 1;
"""

_COUNT_FLAGGED_ACCOUNTS_SQL = """
SELECT COUNT(*) AS total_items
FROM scored_accounts
WHERE run_id = %(run_id)s
  AND risk_tier IN ('HIGH', 'MEDIUM')
  AND (%(risk_tier)s::text IS NULL OR risk_tier = %(risk_tier)s)
  AND (%(plan_tier)s::text IS NULL OR plan_tier = %(plan_tier)s);
"""

_LIST_FLAGGED_ACCOUNTS_SQL = """
SELECT
    account_id,
    plan_tier,
    risk_score,
    risk_tier,
    annual_rev_at_risk
FROM scored_accounts
WHERE run_id = %(run_id)s
  AND risk_tier IN ('HIGH', 'MEDIUM')
  AND (%(risk_tier)s::text IS NULL OR risk_tier = %(risk_tier)s)
  AND (%(plan_tier)s::text IS NULL OR plan_tier = %(plan_tier)s)
ORDER BY risk_score DESC, account_id ASC
LIMIT %(limit)s
OFFSET %(offset)s;
"""

_UPSERT_KNOWLEDGE_DOC_SQL = """
INSERT INTO retention_knowledge (
    doc_id,
    title,
    content,
    doc_type,
    plan_tier,
    risk_tier,
    allowed_roles,
    metadata,
    embedding,
    updated_at
)
VALUES (
    %(doc_id)s,
    %(title)s,
    %(content)s,
    %(doc_type)s,
    %(plan_tier)s,
    %(risk_tier)s,
    %(allowed_roles)s,
    %(metadata)s,
    %(embedding)s,
    NOW()
)
ON CONFLICT (doc_id) DO UPDATE SET
    title = EXCLUDED.title,
    content = EXCLUDED.content,
    doc_type = EXCLUDED.doc_type,
    plan_tier = EXCLUDED.plan_tier,
    risk_tier = EXCLUDED.risk_tier,
    allowed_roles = EXCLUDED.allowed_roles,
    metadata = EXCLUDED.metadata,
    embedding = EXCLUDED.embedding,
    updated_at = NOW();
"""

# Single-query hybrid retrieval:
# 1) Build an OR-relaxed tsquery from plainto_tsquery so natural-language
#    multi-word queries do not collapse to 0 FTS hits when one term is absent,
#    while avoiding double-stemming and remaining safe on arbitrary punctuation.
# 2) Apply RBAC permission & relational metadata filters BEFORE ranking so
#    unauthorized documents never influence scores or leak into candidate sets.
# 3) Rank candidates by pgvector cosine distance (<=>) and PostgreSQL full-text
#    search (ts_rank_cd), then fuse via weighted Reciprocal Rank Fusion (RRF).
HYBRID_SEARCH_SQL = """
WITH parsed_query AS (
    SELECT
        replace(
            plainto_tsquery('english', %(query_text)s)::text,
            ' & ',
            ' | '
        )::tsquery AS tsq
),
filtered AS (
    SELECT
        doc_id,
        title,
        content,
        doc_type,
        plan_tier,
        risk_tier,
        allowed_roles,
        metadata,
        embedding,
        search_tsv,
        created_at
    FROM retention_knowledge
    WHERE allowed_roles @> ARRAY[%(caller_role)s]::text[]
      AND (
          %(plan_tier)s::text IS NULL
          OR plan_tier IS NULL
          OR plan_tier = %(plan_tier)s
      )
      AND (
          %(risk_tier)s::text IS NULL
          OR risk_tier IS NULL
          OR risk_tier = %(risk_tier)s
      )
      AND (%(doc_type)s::text IS NULL OR doc_type = %(doc_type)s)
      AND (%(created_after)s::timestamptz IS NULL OR created_at >= %(created_after)s)
),
vector_ranked AS (
    SELECT
        doc_id,
        GREATEST(0.0, 1.0 - (embedding <=> %(query_embedding)s))::double precision
            AS cosine_similarity,
        ROW_NUMBER() OVER (
            ORDER BY embedding <=> %(query_embedding)s ASC, doc_id ASC
        ) AS vec_rank
    FROM filtered
    ORDER BY embedding <=> %(query_embedding)s ASC, doc_id ASC
    LIMIT %(candidate_limit)s
),
fts_ranked AS (
    SELECT
        f.doc_id,
        ts_rank_cd(f.search_tsv, q.tsq)::double precision AS fts_score,
        ROW_NUMBER() OVER (
            ORDER BY ts_rank_cd(f.search_tsv, q.tsq) DESC, f.doc_id ASC
        ) AS fts_rank
    FROM filtered f
    CROSS JOIN parsed_query q
    WHERE f.search_tsv @@ q.tsq
    ORDER BY fts_score DESC, f.doc_id ASC
    LIMIT %(candidate_limit)s
),
fused AS (
    SELECT
        COALESCE(v.doc_id, f.doc_id) AS doc_id,
        COALESCE(v.cosine_similarity, 0.0) AS cosine_similarity,
        COALESCE(f.fts_score, 0.0) AS fts_score,
        v.vec_rank,
        f.fts_rank,
        (
            %(vector_weight)s::double precision
                * COALESCE(1.0 / (%(rrf_k)s + v.vec_rank), 0.0)
            + %(fts_weight)s::double precision
                * COALESCE(1.0 / (%(rrf_k)s + f.fts_rank), 0.0)
        ) AS rrf_score
    FROM vector_ranked v
    FULL OUTER JOIN fts_ranked f ON v.doc_id = f.doc_id
)
SELECT
    k.doc_id,
    k.title,
    k.content,
    k.doc_type,
    k.plan_tier,
    k.risk_tier,
    k.allowed_roles,
    k.metadata,
    k.created_at,
    fused.cosine_similarity,
    fused.fts_score,
    fused.vec_rank,
    fused.fts_rank,
    fused.rrf_score
FROM fused
JOIN filtered k ON k.doc_id = fused.doc_id
ORDER BY fused.rrf_score DESC, fused.cosine_similarity DESC, k.doc_id ASC
LIMIT %(limit)s;
"""


def _dead_letter_row_params(
    record: DeadLetterRecord,
    *,
    run_id: int | None,
) -> dict[str, Any]:
    """Serialize a DeadLetterRecord into psycopg query parameters."""
    return {
        "run_id": run_id,
        "source": record.source,
        "request_id": record.request_id,
        "account_id": record.account_id,
        "page_number": record.page_number,
        "record_index": record.record_index,
        "error_summary": record.error_summary,
        "validation_errors": Jsonb(
            [err.model_dump() for err in record.validation_errors]
        ),
        "sanitized_payload": Jsonb(record.sanitized_payload),
        "occurred_at": record.occurred_at,
    }


def _row_to_dead_letter_response(row: dict[str, Any]) -> DeadLetterRecordResponse:
    """Hydrate a PostgreSQL row into a DeadLetterRecordResponse."""
    raw_errors = row["validation_errors"] or []
    validation_errors = tuple(
        ValidationErrorDetail.model_validate(item) for item in raw_errors
    )
    return DeadLetterRecordResponse(
        dlq_id=int(row["dlq_id"]),
        run_id=int(row["run_id"]) if row["run_id"] is not None else None,
        source=cast(IngestionSource, row["source"]),
        request_id=(
            str(row["request_id"]) if row["request_id"] is not None else None
        ),
        account_id=(
            str(row["account_id"]) if row["account_id"] is not None else None
        ),
        page_number=(
            int(row["page_number"]) if row["page_number"] is not None else None
        ),
        record_index=int(row["record_index"]),
        error_summary=str(row["error_summary"]),
        validation_errors=validation_errors,
        sanitized_payload=(
            dict(row["sanitized_payload"]) if row["sanitized_payload"] else {}
        ),
        status=cast(DeadLetterStatus, row["status"]),
        occurred_at=cast(datetime, row["occurred_at"]),
        resolved_at=cast(datetime | None, row["resolved_at"]),
    )


class ChurnRepository:
    """Persists churn scoring runs and serves filtered SQL pagination."""

    def __init__(self, db: DatabaseManager) -> None:
        self._db = db

    async def save_run(
        self,
        summary: ChurnSummary,
        *,
        source: IngestionSource,
        dead_letters: Sequence[DeadLetterRecord] = (),
    ) -> int:
        """Persist a churn summary, flagged accounts, and dead letters atomically."""
        async with self._db.connection() as conn:
            async with conn.transaction():
                async with conn.cursor() as cur:
                    await cur.execute(
                        _INSERT_CHURN_RUN_SQL,
                        {
                            "source": source,
                            "generated_at": summary.generated_at,
                            "total_processed": summary.total_processed,
                            "flagged_count": summary.flagged_count,
                            "parse_errors": summary.parse_errors,
                            "dead_letter_count": summary.dead_letter_count,
                            "total_annual_rev_at_risk": (
                                summary.total_annual_rev_at_risk
                            ),
                        },
                    )
                    row = await cur.fetchone()
                    if row is None:
                        msg = "Failed to retrieve run_id after inserting churn run"
                        raise RuntimeError(msg)
                    run_id = int(row["run_id"])

                    if summary.flagged_accounts:
                        account_rows = [
                            {
                                "run_id": run_id,
                                "account_id": account.account_id,
                                "plan_tier": account.plan_tier,
                                "risk_score": account.risk_score,
                                "risk_tier": account.risk_tier,
                                "annual_rev_at_risk": account.annual_rev_at_risk,
                            }
                            for account in summary.flagged_accounts
                        ]
                        await cur.executemany(_INSERT_SCORED_ACCOUNT_SQL, account_rows)

                    if dead_letters:
                        dlq_rows = [
                            _dead_letter_row_params(record, run_id=run_id)
                            for record in dead_letters
                        ]
                        await cur.executemany(_INSERT_DEAD_LETTER_SQL, dlq_rows)

        logger.info(
            "Persisted churn run_id=%d (source=%s, flagged=%d, dead_letters=%d)",
            run_id,
            source,
            len(summary.flagged_accounts),
            len(dead_letters),
        )
        return run_id

    async def list_flagged_accounts(
        self,
        *,
        page: int,
        page_size: int,
        risk_tier: FlaggedRiskTier | None = None,
        plan_tier: str | None = None,
    ) -> PaginatedFlaggedAccountsResponse:
        """Query a paginated, filtered slice of flagged accounts from the latest run."""
        async with self._db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(_LATEST_RUN_SQL)
                latest_run = await cur.fetchone()
                if latest_run is None:
                    return PaginatedFlaggedAccountsResponse(
                        generated_at=None,
                        page=page,
                        page_size=page_size,
                        total_items=0,
                        total_pages=0,
                        has_next=False,
                        items=(),
                    )

                run_id = int(latest_run["run_id"])
                generated_at_raw = latest_run["generated_at"]
                generated_at = (
                    generated_at_raw.isoformat()
                    if isinstance(generated_at_raw, datetime)
                    else str(generated_at_raw)
                )

                filter_params = {
                    "run_id": run_id,
                    "risk_tier": risk_tier,
                    "plan_tier": plan_tier,
                }
                await cur.execute(_COUNT_FLAGGED_ACCOUNTS_SQL, filter_params)
                count_row = await cur.fetchone()
                total_items = int(count_row["total_items"]) if count_row else 0
                total_pages = (
                    math.ceil(total_items / page_size) if total_items > 0 else 0
                )

                offset = (page - 1) * page_size
                await cur.execute(
                    _LIST_FLAGGED_ACCOUNTS_SQL,
                    {
                        **filter_params,
                        "limit": page_size,
                        "offset": offset,
                    },
                )
                rows = await cur.fetchall()

        items = tuple(
            ScoredAccount(
                account_id=str(row["account_id"]),
                plan_tier=str(row["plan_tier"]),
                risk_score=int(row["risk_score"]),
                risk_tier=cast(RiskTier, row["risk_tier"]),
                annual_rev_at_risk=float(row["annual_rev_at_risk"]),
            )
            for row in rows
        )
        return PaginatedFlaggedAccountsResponse(
            generated_at=generated_at,
            page=page,
            page_size=page_size,
            total_items=total_items,
            total_pages=total_pages,
            has_next=page < total_pages,
            items=items,
        )


class KnowledgeRepository:
    """Stores retention playbooks/notes and executes SQL-level hybrid search."""

    def __init__(
        self,
        db: DatabaseManager,
        embedder: EmbeddingProvider,
    ) -> None:
        self._db = db
        self._embedder = embedder

    async def upsert_documents(
        self,
        documents: Sequence[KnowledgeDocumentInput],
    ) -> tuple[str, ...]:
        """Embed and upsert a batch of knowledge documents atomically."""
        if not documents:
            return ()

        texts = [f"{doc.title}\n{doc.content}" for doc in documents]
        embeddings = self._embedder.embed_batch(texts)

        payload_rows = [
            {
                "doc_id": doc.doc_id,
                "title": doc.title,
                "content": doc.content,
                "doc_type": doc.doc_type,
                "plan_tier": doc.plan_tier,
                "risk_tier": doc.risk_tier,
                "allowed_roles": list(doc.allowed_roles),
                "metadata": Jsonb(doc.metadata),
                "embedding": Vector(embedding),
            }
            for doc, embedding in zip(documents, embeddings, strict=True)
        ]

        async with self._db.connection() as conn:
            async with conn.transaction():
                async with conn.cursor() as cur:
                    await cur.executemany(_UPSERT_KNOWLEDGE_DOC_SQL, payload_rows)

        doc_ids = tuple(doc.doc_id for doc in documents)
        logger.info("Upserted %d knowledge documents into pgvector", len(doc_ids))
        return doc_ids

    async def hybrid_search(
        self,
        request: KnowledgeSearchRequest,
    ) -> tuple[KnowledgeSearchResult, ...]:
        """Run RBAC + metadata-filtered SQL hybrid search (pgvector + tsvector RRF)."""
        query_vector = Vector(self._embedder.embed(request.query))
        candidate_limit = max(request.limit * 4, 20)

        params: dict[str, Any] = {
            "caller_role": request.caller_role,
            "plan_tier": request.plan_tier,
            "risk_tier": request.risk_tier,
            "doc_type": request.doc_type,
            "created_after": request.created_after,
            "query_embedding": query_vector,
            "query_text": request.query,
            "candidate_limit": candidate_limit,
            "vector_weight": request.vector_weight,
            "fts_weight": request.fts_weight,
            "rrf_k": request.rrf_k,
            "limit": request.limit,
        }

        async with self._db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(HYBRID_SEARCH_SQL, params)
                rows = await cur.fetchall()

        results = tuple(
            KnowledgeSearchResult(
                doc_id=str(row["doc_id"]),
                title=str(row["title"]),
                content=str(row["content"]),
                doc_type=cast(KnowledgeDocType, row["doc_type"]),
                plan_tier=(
                    str(row["plan_tier"]) if row["plan_tier"] is not None else None
                ),
                risk_tier=cast(RiskTier | None, row["risk_tier"]),
                allowed_roles=tuple(str(r) for r in row["allowed_roles"]),
                metadata=dict(row["metadata"]) if row["metadata"] else {},
                created_at=cast(datetime, row["created_at"]),
                cosine_similarity=round(float(row["cosine_similarity"]), 6),
                fts_score=round(float(row["fts_score"]), 6),
                vec_rank=(
                    int(row["vec_rank"]) if row["vec_rank"] is not None else None
                ),
                fts_rank=(
                    int(row["fts_rank"]) if row["fts_rank"] is not None else None
                ),
                rrf_score=round(float(row["rrf_score"]), 6),
            )
            for row in rows
        )
        logger.info(
            "Hybrid search returned %d results (role=%s, plan_tier=%s, risk_tier=%s)",
            len(results),
            request.caller_role,
            request.plan_tier,
            request.risk_tier,
        )
        return results


class DeadLetterRepository:
    """Persists, queries, and triages PII-scrubbed dead-letter records in Postgres."""

    def __init__(self, db: DatabaseManager) -> None:
        self._db = db

    async def save_records(
        self,
        dead_letters: Sequence[DeadLetterRecord],
        *,
        run_id: int | None = None,
    ) -> tuple[int, ...]:
        """Insert dead-letter records atomically and return assigned dlq_id values."""
        if not dead_letters:
            return ()

        assigned_ids: list[int] = []
        async with self._db.connection() as conn:
            async with conn.transaction():
                async with conn.cursor() as cur:
                    for record in dead_letters:
                        await cur.execute(
                            _INSERT_DEAD_LETTER_SQL,
                            _dead_letter_row_params(record, run_id=run_id),
                        )
                        row = await cur.fetchone()
                        if row is not None:
                            assigned_ids.append(int(row["dlq_id"]))

        logger.warning(
            "Persisted %d dead-letter record(s) to PostgreSQL (run_id=%s)",
            len(assigned_ids),
            run_id,
        )
        return tuple(assigned_ids)

    async def list_records(
        self,
        *,
        page: int,
        page_size: int,
        status: DeadLetterStatus | None = None,
        source: IngestionSource | None = None,
    ) -> PaginatedDeadLettersResponse:
        """Query newest-first paginated dead-letter records with optional filters."""
        filter_params = {"status": status, "source": source}
        async with self._db.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(_COUNT_DEAD_LETTERS_SQL, filter_params)
                count_row = await cur.fetchone()
                total_items = int(count_row["total_items"]) if count_row else 0
                total_pages = (
                    math.ceil(total_items / page_size) if total_items > 0 else 0
                )

                offset = (page - 1) * page_size
                await cur.execute(
                    _LIST_DEAD_LETTERS_SQL,
                    {
                        **filter_params,
                        "limit": page_size,
                        "offset": offset,
                    },
                )
                rows = await cur.fetchall()

        items = tuple(_row_to_dead_letter_response(dict(row)) for row in rows)
        return PaginatedDeadLettersResponse(
            page=page,
            page_size=page_size,
            total_items=total_items,
            total_pages=total_pages,
            has_next=page < total_pages,
            items=items,
        )

    async def update_status(
        self,
        dlq_id: int,
        new_status: DeadLetterStatus,
    ) -> DeadLetterRecordResponse | None:
        """Update the triage status of a dead-letter record by dlq_id."""
        async with self._db.connection() as conn:
            async with conn.transaction():
                async with conn.cursor() as cur:
                    await cur.execute(
                        _UPDATE_DEAD_LETTER_STATUS_SQL,
                        {"dlq_id": dlq_id, "status": new_status},
                    )
                    row = await cur.fetchone()
        if row is None:
            return None
        return _row_to_dead_letter_response(dict(row))
