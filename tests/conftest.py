"""Shared pytest fixtures for api-ingestion-service tests."""

from collections.abc import Callable
from typing import Any

import pytest

from api_ingestion_service.config import PipelineConfig
from api_ingestion_service.models import SubscriberRecord


@pytest.fixture
def default_config() -> PipelineConfig:
    """Return a clean default PipelineConfig isolated from any local .env file."""
    return PipelineConfig(_env_file=None)  # type: ignore[call-arg]


@pytest.fixture
def sample_raw_subscriber_with_pii() -> dict[str, Any]:
    """Return a realistic upstream subscriber payload including PII fields."""
    return {
        "account_id": "ACC-10042",
        "customer_name": "Jordan Patel",
        "email": "j.patel@example.com",
        "phone": "206-555-0142",
        "plan_tier": "Magenta Max",
        "monthly_arpu": 85.50,
        "tenure_months": 4,
        "support_tickets_30d": 4,
        "dropped_call_rate": 0.08,
        "autopay_enabled": False,
        "promo_expiring_days": 12,
    }


@pytest.fixture
def make_subscriber() -> Callable[..., SubscriberRecord]:
    """Factory fixture that builds a valid low-risk SubscriberRecord with overrides."""

    def _factory(**overrides: Any) -> SubscriberRecord:
        base: dict[str, Any] = {
            "account_id": "ACC-90001",
            "plan_tier": "Go5G Plus",
            "monthly_arpu": 100.0,
            "tenure_months": 24,
            "support_tickets_30d": 0,
            "dropped_call_rate": 0.01,
            "autopay_enabled": True,
            "promo_expiring_days": 90,
        }
        base.update(overrides)
        return SubscriberRecord.model_validate(base)

    return _factory
