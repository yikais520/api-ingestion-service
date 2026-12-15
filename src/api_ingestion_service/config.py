"""Validated runtime configuration using pydantic-settings."""

import os
from pathlib import Path
from typing import Literal, Self

from pydantic import Field, SecretStr, model_validator
from pydantic_settings import (
    BaseSettings,
    PydanticBaseSettingsSource,
    SettingsConfigDict,
)

DEFAULT_INPUT_PATH = Path("legacy_scripts/sample_api_payload.json")
DEFAULT_OUTPUT_PATH = Path("legacy_scripts/high_risk_report.json")

type Environment = Literal["development", "staging", "production"]
type LogLevel = Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]
type LogFormat = Literal["auto", "text", "json"]

_DISALLOWED_PRODUCTION_KEYS = frozenset(
    {
        "replace-with-local-service-key",
        "changeme",
        "secret",
        "test-service-key",
    }
)


class PipelineConfig(BaseSettings):
    """Immutable, validated settings loaded from environment variables and .env.

    Environment variables use the ``INGESTION_`` prefix (for example,
    ``INGESTION_LOG_LEVEL=DEBUG`` or ``INGESTION_SERVICE_API_KEY=...``).

    When ``INGESTION_ENVIRONMENT=production`` is set, local ``.env`` file
    loading is disabled so runtime secrets must come exclusively from the
    cloud secret store / environment injection layer.
    """

    model_config = SettingsConfigDict(
        env_prefix="INGESTION_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        frozen=True,
    )

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        """Omit .env files in production so secrets come only from cloud injection."""
        if os.environ.get("INGESTION_ENVIRONMENT", "").strip().lower() == "production":
            return (init_settings, env_settings, file_secret_settings)
        return (init_settings, env_settings, dotenv_settings, file_secret_settings)

    # Deployment environment and observability
    environment: Environment = "development"
    service_name: str = "api-ingestion-service"
    log_level: LogLevel = "INFO"
    log_format: LogFormat = "auto"

    # HTTP server binding & graceful shutdown (override INGESTION_HOST=0.0.0.0)
    host: str = "127.0.0.1"
    port: int = Field(default=8000, ge=1, le=65535)
    shutdown_timeout_seconds: float = Field(default=25.0, gt=0.0, le=120.0)

    # Local file fallback, report output, and dead-letter handling
    input_path: Path = DEFAULT_INPUT_PATH
    output_path: Path = DEFAULT_OUTPUT_PATH
    dead_letter_path: Path | None = None
    dead_letter_max_memory_records: int = Field(default=1000, ge=1, le=10000)

    # Optional PostgreSQL URL (masked via SecretStr; ready for Compose/pgvector/Neon)
    database_url: SecretStr | None = None
    db_pool_min_size: int = Field(default=1, ge=0, le=50)
    db_pool_max_size: int = Field(default=10, ge=1, le=100)
    db_pool_timeout_seconds: float = Field(default=10.0, gt=0.0, le=60.0)

    # Churn scoring thresholds
    high_risk_threshold: int = Field(default=70, ge=1, le=100)
    medium_risk_threshold: int = Field(default=40, ge=0, le=99)
    max_risk_score: int = Field(default=100, ge=1, le=100)

    # Inbound FastAPI service authentication
    service_api_key: SecretStr | None = None

    # Outbound async HTTP client & retry controls
    api_base_url: str | None = None
    api_key: SecretStr | None = None
    http_timeout_seconds: float = Field(default=10.0, gt=0.0, le=120.0)
    http_max_connections: int = Field(default=10, ge=1, le=100)
    http_max_retries: int = Field(default=3, ge=1, le=10)
    http_backoff_min_seconds: float = Field(default=0.5, gt=0.0)
    http_backoff_max_seconds: float = Field(default=8.0, gt=0.0)

    # Outbound OAuth2 Client Credentials flow (optional alternative to static api_key)
    oauth_token_url: str | None = None
    oauth_client_id: str | None = None
    oauth_client_secret: SecretStr | None = None
    oauth_scope: str | None = None
    oauth_refresh_buffer_seconds: int = Field(default=60, ge=0, le=600)

    @property
    def effective_log_format(self) -> Literal["text", "json"]:
        """Resolve ``auto`` to JSON in staging/production and text locally."""
        if self.log_format == "auto":
            return "text" if self.environment == "development" else "json"
        return self.log_format

    @model_validator(mode="after")
    def validate_cross_field_bounds(self) -> Self:
        """Ensure threshold ordering, retry bounds, OAuth2, and prod secrets hold."""
        if self.medium_risk_threshold >= self.high_risk_threshold:
            msg = (
                "medium_risk_threshold must be strictly less than "
                "high_risk_threshold"
            )
            raise ValueError(msg)
        if self.high_risk_threshold > self.max_risk_score:
            msg = "high_risk_threshold cannot exceed max_risk_score"
            raise ValueError(msg)
        if self.http_backoff_min_seconds > self.http_backoff_max_seconds:
            msg = "http_backoff_min_seconds cannot exceed http_backoff_max_seconds"
            raise ValueError(msg)
        if self.db_pool_min_size > self.db_pool_max_size:
            msg = "db_pool_min_size cannot exceed db_pool_max_size"
            raise ValueError(msg)

        oauth_fields = (
            self.oauth_token_url,
            self.oauth_client_id,
            self.oauth_client_secret,
        )
        if any(field is not None for field in oauth_fields) and not all(
            field is not None for field in oauth_fields
        ):
            msg = (
                "oauth_token_url, oauth_client_id, and oauth_client_secret "
                "must all be configured together"
            )
            raise ValueError(msg)

        if self.environment == "production":
            if self.service_api_key is None:
                msg = "service_api_key must be configured when environment='production'"
                raise ValueError(msg)
            raw_key = self.service_api_key.get_secret_value().strip()
            if len(raw_key) < 16 or raw_key in _DISALLOWED_PRODUCTION_KEYS:
                msg = (
                    "service_api_key must be at least 16 characters and cannot use "
                    "a local placeholder value in production"
                )
                raise ValueError(msg)
        return self


def load_config() -> PipelineConfig:
    """Load and validate pipeline settings from environment variables and .env.

    Returns:
        An immutable, validated PipelineConfig instance.
    """
    return PipelineConfig()
