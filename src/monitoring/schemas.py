"""Monitoring schemas — input inference logs and output monitoring results."""

from dataclasses import dataclass
from datetime import datetime

from src.core.schemas import SparkSchema


@dataclass
class InferenceLog(SparkSchema):
    """One row per model inference request.

    This is the expected input schema for monitoring jobs.
    Fields with defaults are optional — not every model logs all fields.
    """

    request_id: str
    model_name: str
    model_version: str
    timestamp: datetime
    prediction: float | None = None
    latency_ms: float | None = None
    error_code: str | None = None
    features: dict[str, float] | None = None


@dataclass
class MonitoringResult(SparkSchema):
    """One row per metric computation per window.

    All metric types write to a single table using this schema.
    The ``metric_name`` column distinguishes metric types, and
    ``details`` holds metric-specific rich data as a JSON string.
    """

    model_name: str
    model_version: str
    metric_name: str
    window_start: datetime
    window_end: datetime
    metric_value: float
    dimensions: dict[str, str] | None = None
    details: str | None = None
    computed_at: datetime = datetime.now()
