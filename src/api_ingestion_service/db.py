"""Async PostgreSQL + pgvector connection pool and schema lifecycle manager."""

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from importlib import resources
from typing import Any, Self
from urllib.parse import urlparse

import psycopg
from pgvector.psycopg import register_vector_async
from psycopg.rows import DictRow, dict_row
from psycopg_pool import AsyncConnectionPool

logger = logging.getLogger(__name__)

_SCHEMA_RESOURCE = "001_init_schema.sql"


def load_schema_sql() -> str:
    """Load the packaged SQL DDL script used to initialize Postgres and pgvector."""
    return (
        resources.files("api_ingestion_service.sql")
        .joinpath(_SCHEMA_RESOURCE)
        .read_text(encoding="utf-8")
    )


def redact_database_url(database_url: str) -> str:
    """Format a PostgreSQL URL for safe logging without credentials."""
    parsed = urlparse(database_url)
    host = parsed.hostname or "unknown-host"
    port = f":{parsed.port}" if parsed.port is not None else ""
    database = parsed.path.lstrip("/") or "default"
    return f"{parsed.scheme}://{host}{port}/{database}"


async def _configure_connection(conn: psycopg.AsyncConnection[Any]) -> None:
    """Register pgvector codecs on each newly created pooled connection."""
    await register_vector_async(conn)


class DatabaseManager:
    """Owns an async psycopg connection pool with pgvector codecs registered.

    Initialization order matters: ``CREATE EXTENSION IF NOT EXISTS vector`` must
    succeed on the target database before pooled connections call
    ``register_vector_async``, otherwise psycopg cannot fetch the ``vector`` OID.
    """

    def __init__(
        self,
        database_url: str,
        *,
        min_size: int = 1,
        max_size: int = 10,
        timeout: float = 10.0,
    ) -> None:
        self._database_url = database_url
        self._min_size = min_size
        self._max_size = max_size
        self._timeout = timeout
        self._pool: AsyncConnectionPool[psycopg.AsyncConnection[DictRow]] | None = None

    @property
    def is_open(self) -> bool:
        """Return True when the underlying connection pool is initialized."""
        return self._pool is not None

    async def initialize_schema(self) -> None:
        """Execute idempotent DDL to enable pgvector and create tables/indexes."""
        schema_sql = load_schema_sql()
        async with await psycopg.AsyncConnection.connect(
            self._database_url,
            autocommit=True,
            connect_timeout=max(1, int(self._timeout)),
        ) as conn:
            await conn.execute(schema_sql)
        logger.info(
            "Initialized PostgreSQL + pgvector schema on %s",
            redact_database_url(self._database_url),
        )

    async def open(self) -> None:
        """Bootstrap the schema and open the async connection pool."""
        if self._pool is not None:
            return

        await self.initialize_schema()

        pool: AsyncConnectionPool[psycopg.AsyncConnection[DictRow]] = (
            AsyncConnectionPool(
                conninfo=self._database_url,
                connection_class=psycopg.AsyncConnection[DictRow],
                min_size=self._min_size,
                max_size=self._max_size,
                timeout=self._timeout,
                open=False,
                configure=_configure_connection,
                check=AsyncConnectionPool.check_connection,
                kwargs={"row_factory": dict_row},
            )
        )
        await pool.open(wait=True)
        self._pool = pool
        logger.info(
            "Opened PostgreSQL connection pool for %s (min=%d, max=%d)",
            redact_database_url(self._database_url),
            self._min_size,
            self._max_size,
        )

    async def close(self) -> None:
        """Gracefully drain and close the async connection pool."""
        if self._pool is None:
            return
        await self._pool.close()
        self._pool = None
        logger.info(
            "Closed PostgreSQL connection pool for %s",
            redact_database_url(self._database_url),
        )

    @asynccontextmanager
    async def connection(self) -> AsyncIterator[psycopg.AsyncConnection[DictRow]]:
        """Yield a pooled async connection with ``dict_row`` and pgvector codecs."""
        if self._pool is None:
            msg = "DatabaseManager pool is not open; call open() first"
            raise RuntimeError(msg)
        async with self._pool.connection() as conn:
            yield conn

    async def ping(self) -> bool:
        """Verify database reachability with a lightweight ``SELECT 1`` probe."""
        if self._pool is None:
            return False
        try:
            async with self.connection() as conn:
                async with conn.cursor() as cur:
                    await cur.execute("SELECT 1 AS ok")
                    row = await cur.fetchone()
                    return row is not None and row.get("ok") == 1
        except psycopg.Error:
            logger.warning(
                "Database health check failed for %s",
                redact_database_url(self._database_url),
                exc_info=True,
            )
            return False

    async def __aenter__(self) -> Self:
        await self.open()
        return self

    async def __aexit__(self, exc_type: object, exc: object, tb: object) -> None:
        await self.close()
