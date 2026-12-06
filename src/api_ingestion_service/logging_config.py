"""Centralized structured logging and request correlation for cloud observability."""

import json
import logging
import re
import sys
import uuid
from contextvars import ContextVar
from datetime import UTC, datetime
from typing import Literal

request_id_ctx: ContextVar[str | None] = ContextVar("request_id", default=None)

_SAFE_REQUEST_ID_PATTERN = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
_STRUCTURED_EXTRA_KEYS = ("method", "path", "status_code", "duration_ms")


def sanitize_request_id(candidate: str | None) -> str:
    """Validate an inbound X-Request-ID header or mint a fresh UUID4 hex token."""
    if candidate is not None:
        stripped = candidate.strip()
        if _SAFE_REQUEST_ID_PATTERN.fullmatch(stripped):
            return stripped
    return uuid.uuid4().hex


class JsonLogFormatter(logging.Formatter):
    """Render single-line JSON log records for Azure Log Analytics / KQL ingestion."""

    def __init__(self, *, service_name: str, environment: str) -> None:
        super().__init__()
        self._service_name = service_name
        self._environment = environment

    def format(self, record: logging.LogRecord) -> str:
        """Serialize a LogRecord into compact JSON with request correlation."""
        timestamp = (
            datetime.fromtimestamp(record.created, tz=UTC)
            .isoformat(timespec="milliseconds")
            .replace("+00:00", "Z")
        )
        payload: dict[str, object] = {
            "timestamp": timestamp,
            "level": record.levelname,
            "logger": record.name,
            "service": self._service_name,
            "environment": self._environment,
            "message": record.getMessage(),
        }

        request_id = request_id_ctx.get()
        if request_id is not None:
            payload["request_id"] = request_id

        for key in _STRUCTURED_EXTRA_KEYS:
            value = getattr(record, key, None)
            if value is not None:
                payload[key] = value

        if record.exc_info is not None:
            payload["exception"] = self.formatException(record.exc_info)

        return json.dumps(payload, ensure_ascii=True, separators=(",", ":"))


class TextLogFormatter(logging.Formatter):
    """Human-readable local formatter that includes request_id when present."""

    def __init__(self) -> None:
        super().__init__(
            fmt="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
            datefmt="%Y-%m-%dT%H:%M:%S",
        )

    def format(self, record: logging.LogRecord) -> str:
        rendered = super().format(record)
        request_id = request_id_ctx.get()
        if request_id is not None:
            return f"{rendered} [request_id={request_id}]"
        return rendered


def configure_logging(
    level: str = "INFO",
    *,
    log_format: Literal["text", "json"] = "text",
    service_name: str = "api-ingestion-service",
    environment: str = "development",
) -> None:
    """Configure root logging in either local text or cloud-native JSON format.

    Args:
        level: Logging level name (for example, "DEBUG", "INFO", or "WARNING").
        log_format: ``"json"`` writes single-line JSON to stdout for cloud log
            collectors (Azure Log Analytics / Container Apps); ``"text"`` writes
            human-readable lines to stderr for local development.
        service_name: Service identifier stamped onto JSON log records.
        environment: Deployment environment stamped onto JSON log records.
    """
    level_map = logging.getLevelNamesMapping()
    numeric_level = level_map.get(level.upper(), logging.INFO)

    stream = sys.stdout if log_format == "json" else sys.stderr
    handler = logging.StreamHandler(stream)
    if log_format == "json":
        handler.setFormatter(
            JsonLogFormatter(service_name=service_name, environment=environment)
        )
    else:
        handler.setFormatter(TextLogFormatter())

    root_logger = logging.getLogger()
    root_logger.handlers.clear()
    root_logger.setLevel(numeric_level)
    root_logger.addHandler(handler)
