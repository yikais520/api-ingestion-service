"""Configuration settings for the subscriber churn ingestion pipeline."""

import os
from dataclasses import dataclass
from pathlib import Path

DEFAULT_INPUT_PATH = Path("legacy_scripts/sample_api_payload.json")
DEFAULT_OUTPUT_PATH = Path("legacy_scripts/high_risk_report.json")


@dataclass(frozen=True)
class PipelineConfig:
    """Immutable runtime settings and scoring thresholds for the pipeline.

    Attributes:
        input_path: Location of the incoming subscriber JSON payload.
        output_path: Destination path for the generated churn summary report.
        log_level: Minimum severity level emitted by application loggers.
        high_risk_threshold: Minimum score classified as HIGH churn risk.
        medium_risk_threshold: Minimum score classified as MEDIUM churn risk.
        max_risk_score: Upper cap applied to any subscriber's risk score.
    """

    input_path: Path = DEFAULT_INPUT_PATH
    output_path: Path = DEFAULT_OUTPUT_PATH
    log_level: str = "INFO"
    high_risk_threshold: int = 70
    medium_risk_threshold: int = 40
    max_risk_score: int = 100


def load_config() -> PipelineConfig:
    """Build pipeline configuration from environment variables with safe defaults.

    Returns:
        An immutable PipelineConfig instance.
    """
    input_path = Path(os.getenv("INGESTION_INPUT_PATH", str(DEFAULT_INPUT_PATH)))
    output_path = Path(os.getenv("INGESTION_OUTPUT_PATH", str(DEFAULT_OUTPUT_PATH)))
    log_level = os.getenv("INGESTION_LOG_LEVEL", "INFO")

    return PipelineConfig(
        input_path=input_path,
        output_path=output_path,
        log_level=log_level,
    )
