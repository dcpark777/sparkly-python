"""Tests for data drift metric."""

import json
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

from src.monitoring.metrics.data_drift import DataDriftMetric

SCHEMA = StructType(
    [
        StructField("request_id", StringType(), nullable=False),
        StructField("model_name", StringType(), nullable=False),
        StructField("model_version", StringType(), nullable=False),
        StructField("timestamp", TimestampType(), nullable=False),
        StructField("features", MapType(StringType(), DoubleType()), nullable=True),
    ]
)


@pytest.mark.integration
class TestDataDriftMetric:
    def test_computes_per_feature_stats(self, spark: SparkSession):
        data = [
            ("r1", "model_a", "v1", datetime(2025, 6, 15, 10, 0), {"amount": 50.0, "age": 25.0}),
            ("r2", "model_a", "v1", datetime(2025, 6, 15, 10, 5), {"amount": 30.0, "age": 30.0}),
            ("r3", "model_a", "v1", datetime(2025, 6, 15, 10, 10), {"amount": 100.0, "age": 35.0}),
        ]
        df = spark.createDataFrame(data, schema=SCHEMA)

        metric = DataDriftMetric()
        result = metric.compute_batch(df, "1 hour", "1 hour", params={})
        rows = result.collect()

        # One row per feature
        features = {r.dimensions["feature"] for r in rows}
        assert features == {"amount", "age"}

        for row in rows:
            assert row.metric_name == "data_drift"
            details = json.loads(row.details)
            assert "mean" in details
            assert "stddev" in details
            assert details["sample_count"] == 3

    def test_feature_filter(self, spark: SparkSession):
        data = [
            ("r1", "model_a", "v1", datetime(2025, 6, 15, 10, 0), {"amount": 50.0, "age": 25.0}),
            ("r2", "model_a", "v1", datetime(2025, 6, 15, 10, 5), {"amount": 30.0, "age": 30.0}),
        ]
        df = spark.createDataFrame(data, schema=SCHEMA)

        metric = DataDriftMetric()
        result = metric.compute_batch(df, "1 hour", "1 hour", params={"features": ["amount"]})
        rows = result.collect()

        features = {r.dimensions["feature"] for r in rows}
        assert features == {"amount"}
