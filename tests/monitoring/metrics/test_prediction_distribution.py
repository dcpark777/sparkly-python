"""Tests for prediction distribution metric."""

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

from src.monitoring.metrics.prediction_distribution import PredictionDistributionMetric

SCHEMA = StructType(
    [
        StructField("request_id", StringType(), nullable=False),
        StructField("model_name", StringType(), nullable=False),
        StructField("model_version", StringType(), nullable=False),
        StructField("timestamp", TimestampType(), nullable=False),
        StructField("prediction", DoubleType(), nullable=True),
    ]
)


@pytest.mark.integration
class TestPredictionDistributionMetric:
    def test_computes_distribution_stats(self, spark: SparkSession):
        data = [
            ("r1", "model_a", "v1", datetime(2025, 6, 15, 10, 0), 0.1),
            ("r2", "model_a", "v1", datetime(2025, 6, 15, 10, 5), 0.5),
            ("r3", "model_a", "v1", datetime(2025, 6, 15, 10, 10), 0.9),
        ]
        df = spark.createDataFrame(data, schema=SCHEMA)

        metric = PredictionDistributionMetric()
        result = metric.compute_batch(df, "1 hour", "1 hour", params={})
        row = result.collect()[0]

        assert row.metric_name == "prediction_distribution"
        details = json.loads(row.details)
        assert details["prediction_count"] == 3
        assert details["min_prediction"] == 0.1
        assert details["max_prediction"] == 0.9
        assert abs(details["mean_prediction"] - 0.5) < 0.01

    def test_null_predictions_excluded_from_count(self, spark: SparkSession):
        data = [
            ("r1", "model_a", "v1", datetime(2025, 6, 15, 10, 0), 0.5),
            ("r2", "model_a", "v1", datetime(2025, 6, 15, 10, 5), None),
            ("r3", "model_a", "v1", datetime(2025, 6, 15, 10, 10), 0.8),
        ]
        df = spark.createDataFrame(data, schema=SCHEMA)

        metric = PredictionDistributionMetric()
        result = metric.compute_batch(df, "1 hour", "1 hour", params={})
        row = result.collect()[0]

        details = json.loads(row.details)
        # count(prediction) excludes nulls
        assert details["prediction_count"] == 2
