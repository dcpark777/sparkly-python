"""Tests for feature store transformations and schemas."""

from datetime import datetime

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.feature_store.schemas import UserFeatures
from src.feature_store.transformations import compute_batch_daily_features, compute_batch_hourly_features

# ── Schema tests ──────────────────────────────────────────


class TestUserFeaturesSchema:
    def test_spark_schema_fields(self):
        schema = UserFeatures.spark_schema()
        field_names = [f.name for f in schema.fields]
        assert field_names == [
            "user_id",
            "tx_count_1h",
            "tx_amount_sum_1h",
            "tx_amount_avg_24h",
            "unique_merchants_24h",
            "max_amount_24h",
            "computed_at",
        ]

    def test_spark_schema_types(self):
        schema = UserFeatures.spark_schema()
        assert isinstance(schema["user_id"].dataType, StringType)
        assert isinstance(schema["tx_count_1h"].dataType, LongType)
        assert isinstance(schema["tx_amount_sum_1h"].dataType, DoubleType)
        assert isinstance(schema["computed_at"].dataType, TimestampType)

    def test_to_dict(self):
        f = UserFeatures(
            user_id="u_100",
            tx_count_1h=5,
            tx_amount_sum_1h=250.0,
            tx_amount_avg_24h=50.0,
            unique_merchants_24h=3,
            max_amount_24h=100.0,
            computed_at=datetime(2025, 6, 15, 12, 0),
        )
        d = f.to_dict()
        assert d["user_id"] == "u_100"
        assert d["tx_count_1h"] == 5


# ── Transformation tests (batch equivalents) ─────────────


TRANSACTION_SCHEMA = StructType(
    [
        StructField("transaction_id", StringType(), nullable=False),
        StructField("user_id", StringType(), nullable=False),
        StructField("amount", DoubleType(), nullable=False),
        StructField("merchant", StringType(), nullable=True),
        StructField("timestamp", TimestampType(), nullable=False),
    ]
)


@pytest.mark.integration
class TestBatchHourlyFeatures:
    def test_computes_counts_and_sums(self, spark: SparkSession):
        data = [
            ("tx_1", "u_100", 50.0, "Amazon", datetime(2025, 6, 15, 10, 0)),
            ("tx_2", "u_100", 30.0, "Amazon", datetime(2025, 6, 15, 10, 15)),
            ("tx_3", "u_100", 20.0, "Starbucks", datetime(2025, 6, 15, 10, 30)),
            ("tx_4", "u_200", 100.0, "Target", datetime(2025, 6, 15, 10, 0)),
        ]
        df = spark.createDataFrame(data, schema=TRANSACTION_SCHEMA)
        result = compute_batch_hourly_features(df)

        # u_100's last row (10:30) should see all 3 txns within the hour
        u100_rows = result.filter("user_id = 'u_100'").orderBy("timestamp").collect()
        last_row = u100_rows[-1]
        assert last_row.tx_count_1h == 3
        assert last_row.tx_amount_sum_1h == 100.0

        # u_200 has 1 transaction
        u200_rows = result.filter("user_id = 'u_200'").collect()
        assert u200_rows[0].tx_count_1h == 1
        assert u200_rows[0].tx_amount_sum_1h == 100.0


@pytest.mark.integration
class TestBatchDailyFeatures:
    def test_computes_daily_aggregates(self, spark: SparkSession):
        data = [
            ("tx_1", "u_100", 50.0, "Amazon", datetime(2025, 6, 15, 8, 0)),
            ("tx_2", "u_100", 30.0, "Starbucks", datetime(2025, 6, 15, 12, 0)),
            ("tx_3", "u_100", 120.0, "BestBuy", datetime(2025, 6, 15, 18, 0)),
        ]
        df = spark.createDataFrame(data, schema=TRANSACTION_SCHEMA)
        result = compute_batch_daily_features(df)

        row = result.filter("user_id = 'u_100'").first()
        assert row.unique_merchants_24h == 3
        assert row.max_amount_24h == 120.0
