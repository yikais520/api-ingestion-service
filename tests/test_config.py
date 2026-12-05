"""Unit tests for pydantic-settings configuration and cross-field validation."""

import pytest
from pydantic import ValidationError

from api_ingestion_service.config import PipelineConfig


def test_config_loads_from_prefixed_env_vars(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Environment variables with INGESTION_ prefix populate PipelineConfig."""
    monkeypatch.setenv("INGESTION_LOG_LEVEL", "DEBUG")
    monkeypatch.setenv("INGESTION_HIGH_RISK_THRESHOLD", "80")
    monkeypatch.setenv("INGESTION_MEDIUM_RISK_THRESHOLD", "45")
    monkeypatch.setenv("INGESTION_SERVICE_API_KEY", "super-secret-key")

    cfg = PipelineConfig(_env_file=None)  # type: ignore[call-arg]

    assert cfg.log_level == "DEBUG"
    assert cfg.high_risk_threshold == 80
    assert cfg.medium_risk_threshold == 45
    assert cfg.service_api_key is not None
    assert cfg.service_api_key.get_secret_value() == "super-secret-key"


def test_secret_str_masks_credentials_in_repr_and_str() -> None:
    """SecretStr fields never expose raw secrets in string representations."""
    cfg = PipelineConfig(
        _env_file=None,  # type: ignore[call-arg]
        service_api_key="my-inbound-secret",  # type: ignore[arg-type]
        api_key="my-upstream-secret",  # type: ignore[arg-type]
    )

    rendered = f"{cfg!r} {cfg.service_api_key} {cfg.api_key}"
    assert "my-inbound-secret" not in rendered
    assert "my-upstream-secret" not in rendered


def test_config_rejects_invalid_threshold_ordering() -> None:
    """medium_risk_threshold must be strictly less than high_risk_threshold."""
    with pytest.raises(ValidationError, match="strictly less than"):
        PipelineConfig(
            _env_file=None,  # type: ignore[call-arg]
            medium_risk_threshold=70,
            high_risk_threshold=70,
        )

    with pytest.raises(ValidationError, match="cannot exceed max_risk_score"):
        PipelineConfig(
            _env_file=None,  # type: ignore[call-arg]
            high_risk_threshold=90,
            max_risk_score=80,
        )


def test_config_rejects_inverted_backoff_bounds() -> None:
    """http_backoff_min_seconds cannot exceed http_backoff_max_seconds."""
    with pytest.raises(ValidationError, match="http_backoff_min_seconds"):
        PipelineConfig(
            _env_file=None,  # type: ignore[call-arg]
            http_backoff_min_seconds=10.0,
            http_backoff_max_seconds=2.0,
        )


def test_config_requires_complete_oauth2_triad() -> None:
    """Setting any OAuth2 credential without all three fails fast at startup."""
    with pytest.raises(ValidationError, match="must all be configured together"):
        PipelineConfig(
            _env_file=None,  # type: ignore[call-arg]
            oauth_token_url="https://auth.example.com/token",
            oauth_client_id="client-123",
        )

    valid_cfg = PipelineConfig(
        _env_file=None,  # type: ignore[call-arg]
        oauth_token_url="https://auth.example.com/token",
        oauth_client_id="client-123",
        oauth_client_secret="secret-xyz",  # type: ignore[arg-type]
    )
    assert valid_cfg.oauth_client_secret is not None
    assert valid_cfg.oauth_client_secret.get_secret_value() == "secret-xyz"


def test_config_server_binding_and_database_url_masking(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Server host/port and SecretStr database_url load and validate cleanly."""
    monkeypatch.setenv("INGESTION_HOST", "0.0.0.0")
    monkeypatch.setenv("INGESTION_PORT", "8080")
    monkeypatch.setenv(
        "INGESTION_DATABASE_URL",
        "postgresql://user:supersecret@db:5432/churn_db",
    )

    cfg = PipelineConfig(_env_file=None)  # type: ignore[call-arg]

    assert cfg.host == "0.0.0.0"
    assert cfg.port == 8080
    assert cfg.database_url is not None
    assert cfg.database_url.get_secret_value() == (
        "postgresql://user:supersecret@db:5432/churn_db"
    )
    assert "supersecret" not in f"{cfg!r} {cfg.database_url}"

    with pytest.raises(ValidationError):
        PipelineConfig(_env_file=None, port=0)  # type: ignore[call-arg]
    with pytest.raises(ValidationError):
        PipelineConfig(_env_file=None, port=70000)  # type: ignore[call-arg]


def test_config_rejects_inverted_db_pool_bounds() -> None:
    """db_pool_min_size cannot exceed db_pool_max_size."""
    with pytest.raises(ValidationError, match="db_pool_min_size"):
        PipelineConfig(
            _env_file=None,  # type: ignore[call-arg]
            db_pool_min_size=12,
            db_pool_max_size=4,
        )
