"""Entry point for the subscriber churn API ingestion service."""

import asyncio
import logging

from api_ingestion_service.client import SubscriberAPIClient
from api_ingestion_service.config import load_config
from api_ingestion_service.loader import load_subscribers, save_churn_summary
from api_ingestion_service.logging_config import configure_logging
from api_ingestion_service.scoring import build_churn_summary

logger = logging.getLogger(__name__)


async def run_pipeline() -> None:
    """Run the async subscriber ingestion and churn risk reporting pipeline."""
    config = load_config()
    configure_logging(
        config.log_level,
        log_format=config.effective_log_format,
        service_name=config.service_name,
        environment=config.environment,
    )

    logger.info("Starting subscriber churn ingestion pipeline")
    if config.api_base_url is not None:
        async with SubscriberAPIClient(config) as client:
            subscribers = await client.fetch_all_subscribers()
    else:
        subscribers = load_subscribers(config.input_path)

    summary = build_churn_summary(subscribers, config)
    save_churn_summary(summary, config.output_path)
    logger.info("Pipeline completed successfully")


def main() -> None:
    """Synchronous CLI wrapper that runs the async ingestion pipeline."""
    asyncio.run(run_pipeline())
