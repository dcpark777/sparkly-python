"""Tests for latency & throughput metric."""

import json
from datetime import datetime

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.monitoring.metrics.latency_throughput import LatencyThroughputMetric

SCHEMA = StructType(
    [
        StructField("request_id", StringType(), nullable=False),
        StructField("model_name", StringType(), nullable=False),
        StructField("model_version", StringType(), nullable=False),
        StructField("timestamp", TimestampType(), nullable=False),
        StructField("latency_ms", DoubleType(), nullable=True),
    ]
)


@pytest.mark.integration
class TestLatencyThroughputMetric:
    def test_compute_batch_produces_results(self, spark: SparkSession):
        data = [
            ("r1", "model_a", "v1", datetime(2025, 6, 15, 10, 0), 10.0),
            ("r2", "model_a", "v1", datetime(2025, 6, 15, 10, 5), 20.0),
            ("r3", "model_a", "v1", datetime(2025, 6, 15, 10, 10), 30.0),
            ("r4", "model_a", "v1", datetime(2025, 6, 15, 10, 15), 50.0),
        ]
        df = spark.createDataFrame(data, schema=SCHEMA)

        metric = LatencyThroughputMetric()
        result = metric.compute_batch(df, "1 hour", "1 hour", params={})
        rows = result.collect()

        assert len(rows) > 0
        row = rows[0]
        assert row.metric_name == "latency_throughput"
        assert row.model_name == "model_a"
        assert row.metric_value is not None

        details = json.loads(row.details)
        assert details["request_count"] == 4
        assert "avg_latency" in details
        assert "p50" in details
        assert "p95" in details
        assert "p99" in details

    def test_custom_percentiles(self, spark: SparkSession):
        data = [
            ("r1", "model_a", "v1", datetime(2025, 6, 15, 10, 0), 10.0),
            ("r2", "model_a", "v1", datetime(2025, 6, 15, 10, 5), 20.0),
        ]
        df = spark.createDataFrame(data, schema=SCHEMA)

        metric = LatencyThroughputMetric()
        result = metric.compute_batch(df, "1 hour", "1 hour", params={"percentiles": [0.5, 0.9]})
        row = result.collect()[0]

        details = json.loads(row.details)
        assert "p50" in details
        assert "p90" in details
