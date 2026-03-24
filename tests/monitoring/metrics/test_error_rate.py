"""Tests for error rate metric."""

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

from src.monitoring.metrics.error_rate import ErrorRateMetric

SCHEMA = StructType(
    [
        StructField("request_id", StringType(), nullable=False),
        StructField("model_name", StringType(), nullable=False),
        StructField("model_version", StringType(), nullable=False),
        StructField("timestamp", TimestampType(), nullable=False),
        StructField("prediction", DoubleType(), nullable=True),
        StructField("error_code", StringType(), nullable=True),
    ]
)


@pytest.mark.integration
class TestErrorRateMetric:
    def test_computes_error_rate(self, spark: SparkSession):
        data = [
            ("r1", "model_a", "v1", datetime(2025, 6, 15, 10, 0), 0.5, None),
            ("r2", "model_a", "v1", datetime(2025, 6, 15, 10, 5), None, "TIMEOUT"),
            ("r3", "model_a", "v1", datetime(2025, 6, 15, 10, 10), 0.8, None),
            ("r4", "model_a", "v1", datetime(2025, 6, 15, 10, 15), None, "MODEL_ERR"),
        ]
        df = spark.createDataFrame(data, schema=SCHEMA)

        metric = ErrorRateMetric()
        result = metric.compute_batch(df, "1 hour", "1 hour", params={})
        row = result.collect()[0]

        assert row.metric_name == "error_rate"
        details = json.loads(row.details)
        assert details["total_count"] == 4
        assert details["error_count"] == 2
        assert details["null_prediction_count"] == 2
        assert abs(details["error_rate"] - 0.5) < 0.01

    def test_zero_errors(self, spark: SparkSession):
        data = [
            ("r1", "model_a", "v1", datetime(2025, 6, 15, 10, 0), 0.5, None),
            ("r2", "model_a", "v1", datetime(2025, 6, 15, 10, 5), 0.8, None),
        ]
        df = spark.createDataFrame(data, schema=SCHEMA)

        metric = ErrorRateMetric()
        result = metric.compute_batch(df, "1 hour", "1 hour", params={})
        row = result.collect()[0]

        details = json.loads(row.details)
        assert details["error_count"] == 0
        assert details["error_rate"] == 0.0
