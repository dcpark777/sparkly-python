"""Tests for metric plugin registry."""

import pytest

# Importing the metrics package triggers registration
import src.monitoring.metrics  # noqa: F401
from src.monitoring.metrics.registry import get_metric, get_metrics


class TestRegistry:
    def test_get_known_metric(self):
        metric = get_metric("latency_throughput")
        assert metric.name() == "latency_throughput"

    def test_get_all_builtin_metrics(self):
        names = ["latency_throughput", "error_rate", "prediction_distribution", "data_drift"]
        metrics = get_metrics(names)
        assert len(metrics) == 4
        assert {m.name() for m in metrics} == set(names)

    def test_get_unknown_metric_raises(self):
        with pytest.raises(ValueError, match="Unknown metric.*nonexistent"):
            get_metric("nonexistent")

    def test_get_metrics_preserves_order(self):
        names = ["error_rate", "latency_throughput"]
        metrics = get_metrics(names)
        assert [m.name() for m in metrics] == names
