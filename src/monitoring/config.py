"""Monitoring-specific configuration, parsed from JobConfig.extra."""

from pydantic import BaseModel

from src.core.utils.config import JobConfig


class WindowConfig(BaseModel):
    """Time window configuration for metric aggregation."""

    duration: str = "1 hour"
    slide: str = "15 minutes"
    watermark: str = "10 minutes"


class MetricConfig(BaseModel):
    """Configuration for a single metric plugin."""

    name: str
    enabled: bool = True
    params: dict = {}


class MonitoringConfig(BaseModel):
    """Monitoring-specific configuration extracted from JobConfig.extra."""

    model_name: str
    model_version: str = "latest"
    window: WindowConfig = WindowConfig()
    metrics: list[MetricConfig] = []
    baseline_path: str | None = None


def parse_monitoring_config(config: JobConfig) -> MonitoringConfig:
    """Parse monitoring-specific config from JobConfig.extra."""
    return MonitoringConfig(**config.extra)
