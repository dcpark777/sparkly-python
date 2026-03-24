"""Monitoring metric plugins.

Import all metric modules here to trigger registration via @register_metric.
"""

from src.monitoring.metrics import (  # noqa: F401
    data_drift,
    error_rate,
    latency_throughput,
    prediction_distribution,
)
