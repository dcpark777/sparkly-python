"""Tests for monitoring transformations (apply_metrics_batch)."""

from datetime import datetime

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DoubleType,
    MapType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# Trigger metric registration
import src.monitoring.metrics  # noqa: F401
from src.monitoring.config import MetricConfig, MonitoringConfig
from src.monitoring.metrics.registry import get_metrics
from src.monitoring.transformations import apply_metrics_batch

INFERENCE_LOG_SCHEMA = StructType(
    [
        StructField("request_id", StringType(), nullable=False),
        StructField("model_name", StringType(), nullable=False),
        StructField("model_version", StringType(), nullable=False),
        StructField("timestamp", TimestampType(), nullable=False),
        StructField("prediction", DoubleType(), nullable=True),
        StructField("latency_ms", DoubleType(), nullable=True),
        StructField("error_code", StringType(), nullable=True),
        StructField("features", MapType(StringType(), DoubleType()), nullable=True),
    ]
)


def _make_test_data(spark: SparkSession):
    data = [
        ("req_1", "fraud_detector", "v2.1", datetime(2025, 6, 15, 10, 0), 0.85, 12.0, None, {"amount": 50.0}),
        ("req_2", "fraud_detector", "v2.1", datetime(2025, 6, 15, 10, 5), 0.2, 15.0, None, {"amount": 30.0}),
        ("req_3", "fraud_detector", "v2.1", datetime(2025, 6, 15, 10, 10), None, 8.0, "TIMEOUT", {"amount": 100.0}),
        ("req_4", "fraud_detector", "v2.1", datetime(2025, 6, 15, 10, 20), 0.95, 200.0, None, {"amount": 5000.0}),
        ("req_5", "fraud_detector", "v2.1", datetime(2025, 6, 15, 10, 30), 0.1, 10.0, "MODEL_ERR", {"amount": 25.0}),
    ]
    return spark.createDataFrame(data, schema=INFERENCE_LOG_SCHEMA)


def _make_config(metric_names: list[str]) -> MonitoringConfig:
    return MonitoringConfig(
        model_name="fraud_detector",
        model_version="v2.1",
        metrics=[MetricConfig(name=n) for n in metric_names],
    )


@pytest.mark.integration
class TestApplyMetricsBatch:
    def test_single_metric(self, spark: SparkSession):
        df = _make_test_data(spark)
        config = _make_config(["latency_throughput"])
        metrics = get_metrics(["latency_throughput"])

        result = apply_metrics_batch(df, metrics, config.metrics, config)
        rows = result.collect()

        assert len(rows) > 0
        assert all(r.metric_name == "latency_throughput" for r in rows)

    def test_multiple_metrics_union(self, spark: SparkSession):
        df = _make_test_data(spark)
        names = ["latency_throughput", "error_rate"]
        config = _make_config(names)
        metrics = get_metrics(names)

        result = apply_metrics_batch(df, metrics, config.metrics, config)
        metric_names = {r.metric_name for r in result.collect()}

        assert metric_names == {"latency_throughput", "error_rate"}

    def test_all_metrics(self, spark: SparkSession):
        df = _make_test_data(spark)
        names = ["latency_throughput", "error_rate", "prediction_distribution", "data_drift"]
        config = _make_config(names)
        metrics = get_metrics(names)

        result = apply_metrics_batch(df, metrics, config.metrics, config)
        metric_names = {r.metric_name for r in result.collect()}

        assert metric_names == set(names)

    def test_output_schema_columns(self, spark: SparkSession):
        df = _make_test_data(spark)
        config = _make_config(["error_rate"])
        metrics = get_metrics(["error_rate"])

        result = apply_metrics_batch(df, metrics, config.metrics, config)
        expected_cols = {
            "model_name", "model_version", "metric_name",
            "window_start", "window_end", "metric_value",
            "dimensions", "details", "computed_at",
        }
        assert set(result.columns) == expected_cols
