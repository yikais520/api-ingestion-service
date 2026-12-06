"""Unit tests for cloud-native JSON log formatting and request ID correlation."""

import json
import logging

import pytest

from api_ingestion_service.logging_config import (
    JsonLogFormatter,
    configure_logging,
    request_id_ctx,
    sanitize_request_id,
)


def test_sanitize_request_id_accepts_safe_tokens_and_rejects_injection() -> None:
    """Valid correlation headers pass through; newlines/unsafe chars mint UUID hex."""
    assert sanitize_request_id("req-abc_123.45") == "req-abc_123.45"

    minted_none = sanitize_request_id(None)
    assert len(minted_none) == 32

    minted_injected = sanitize_request_id("bad\n{\"injected\":true}")
    assert len(minted_injected) == 32
    assert "\n" not in minted_injected


def test_json_log_formatter_emits_structured_fields_and_request_id() -> None:
    """JsonLogFormatter outputs single-line JSON ready for Azure Log Analytics."""
    formatter = JsonLogFormatter(
        service_name="api-ingestion-service",
        environment="production",
    )
    record = logging.LogRecord(
        name="api_ingestion_service.api",
        level=logging.INFO,
        pathname=__file__,
        lineno=42,
        msg="HTTP request completed",
        args=(),
        exc_info=None,
    )
    record.method = "POST"
    record.path = "/v1/knowledge/search"
    record.status_code = 200
    record.duration_ms = 12.34

    token = request_id_ctx.set("corr-789")
    try:
        rendered = formatter.format(record)
    finally:
        request_id_ctx.reset(token)

    assert "\n" not in rendered
    parsed = json.loads(rendered)
    assert parsed["level"] == "INFO"
    assert parsed["logger"] == "api_ingestion_service.api"
    assert parsed["service"] == "api-ingestion-service"
    assert parsed["environment"] == "production"
    assert parsed["message"] == "HTTP request completed"
    assert parsed["request_id"] == "corr-789"
    assert parsed["method"] == "POST"
    assert parsed["path"] == "/v1/knowledge/search"
    assert parsed["status_code"] == 200
    assert parsed["duration_ms"] == 12.34
    assert parsed["timestamp"].endswith("Z")


def test_configure_logging_json_writes_single_line_json_to_stdout(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """configure_logging(log_format='json') routes structured JSON to stdout."""
    configure_logging(
        "INFO",
        log_format="json",
        service_name="api-ingestion-service",
        environment="production",
    )
    try:
        logging.getLogger("test.json").info("Cloud startup probe")
    finally:
        configure_logging("INFO", log_format="text")

    captured = capsys.readouterr()
    assert captured.err == ""
    payload = json.loads(captured.out.strip())
    assert payload["message"] == "Cloud startup probe"
    assert payload["environment"] == "production"
