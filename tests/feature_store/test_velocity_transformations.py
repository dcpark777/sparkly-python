"""Tests for velocity feature transformations and schema."""

from datetime import datetime, timedelta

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

from src.feature_store.schemas import VelocityFeatures
from src.feature_store.transformations import compute_batch_email_frequency, compute_batch_velocity_features

# ── Schema tests ──────────────────────────────────────────


class TestVelocityFeaturesSchema:
    def test_spark_schema_fields(self):
        schema = VelocityFeatures.spark_schema()
        field_names = [f.name for f in schema.fields]
        assert field_names == [
            "user_id",
            "avg_time_between_tx",
            "min_time_between_tx",
            "amount_delta",
            "avg_amount_delta",
            "tx_frequency_acceleration",
            "email_tx_count_1d",
            "email_tx_count_2d",
            "email_tx_count_3d",
            "email_tx_count_5d",
            "email_tx_count_7d",
            "computed_at",
        ]

    def test_spark_schema_types(self):
        schema = VelocityFeatures.spark_schema()
        assert isinstance(schema["user_id"].dataType, StringType)
        assert isinstance(schema["avg_time_between_tx"].dataType, DoubleType)
        assert isinstance(schema["min_time_between_tx"].dataType, DoubleType)
        assert isinstance(schema["amount_delta"].dataType, DoubleType)
        assert isinstance(schema["tx_frequency_acceleration"].dataType, DoubleType)
        assert isinstance(schema["email_tx_count_1d"].dataType, LongType)
        assert isinstance(schema["email_tx_count_7d"].dataType, LongType)
        assert isinstance(schema["computed_at"].dataType, TimestampType)

    def test_to_dict(self):
        v = VelocityFeatures(
            user_id="u_100",
            avg_time_between_tx=300.0,
            min_time_between_tx=60.0,
            amount_delta=25.0,
            avg_amount_delta=10.0,
            tx_frequency_acceleration=1.5,
            email_tx_count_1d=5,
            email_tx_count_2d=10,
            email_tx_count_3d=15,
            email_tx_count_5d=20,
            email_tx_count_7d=25,
            computed_at=datetime(2025, 6, 15, 12, 0),
        )
        d = v.to_dict()
        assert d["user_id"] == "u_100"
        assert d["avg_time_between_tx"] == 300.0
        assert d["email_tx_count_7d"] == 25


# ── Batch velocity transformation tests ──────────────────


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
class TestBatchVelocityFeatures:
    def test_time_gaps(self, spark: SparkSession):
        """Transactions 10 minutes apart should have avg/min gap of 600 seconds."""
        data = [
            ("tx_1", "u_100", 50.0, "Amazon", datetime(2025, 6, 15, 10, 0)),
            ("tx_2", "u_100", 30.0, "Amazon", datetime(2025, 6, 15, 10, 10)),
            ("tx_3", "u_100", 20.0, "Amazon", datetime(2025, 6, 15, 10, 20)),
        ]
        df = spark.createDataFrame(data, schema=TRANSACTION_SCHEMA)
        result = compute_batch_velocity_features(df)

        row = result.filter("user_id = 'u_100'").first()
        assert row.avg_time_between_tx == 600.0
        assert row.min_time_between_tx == 600.0

    def test_amount_deltas(self, spark: SparkSession):
        """Amount delta should be last - previous, avg should be average of all deltas."""
        data = [
            ("tx_1", "u_100", 100.0, "A", datetime(2025, 6, 15, 10, 0)),
            ("tx_2", "u_100", 150.0, "A", datetime(2025, 6, 15, 10, 10)),
            ("tx_3", "u_100", 200.0, "A", datetime(2025, 6, 15, 10, 20)),
        ]
        df = spark.createDataFrame(data, schema=TRANSACTION_SCHEMA)
        result = compute_batch_velocity_features(df)

        row = result.filter("user_id = 'u_100'").first()
        # Last delta: 200 - 150 = 50
        assert row.amount_delta == 50.0
        # Avg delta: (50 + 50) / 2 = 50
        assert row.avg_amount_delta == 50.0

    def test_single_transaction(self, spark: SparkSession):
        """Single transaction should produce zero velocity (no lag available)."""
        data = [
            ("tx_1", "u_100", 100.0, "A", datetime(2025, 6, 15, 10, 0)),
        ]
        df = spark.createDataFrame(data, schema=TRANSACTION_SCHEMA)
        result = compute_batch_velocity_features(df)

        row = result.filter("user_id = 'u_100'").first()
        assert row.avg_time_between_tx == 0.0
        assert row.min_time_between_tx == 0.0
        assert row.amount_delta == 0.0

    def test_multiple_users(self, spark: SparkSession):
        """Each user should get independent velocity features."""
        data = [
            ("tx_1", "u_100", 50.0, "A", datetime(2025, 6, 15, 10, 0)),
            ("tx_2", "u_100", 100.0, "A", datetime(2025, 6, 15, 10, 10)),
            ("tx_3", "u_200", 200.0, "B", datetime(2025, 6, 15, 10, 0)),
            ("tx_4", "u_200", 50.0, "B", datetime(2025, 6, 15, 10, 5)),
        ]
        df = spark.createDataFrame(data, schema=TRANSACTION_SCHEMA)
        result = compute_batch_velocity_features(df)

        users = {r.user_id for r in result.collect()}
        assert users == {"u_100", "u_200"}

        u100 = result.filter("user_id = 'u_100'").first()
        assert u100.amount_delta == 50.0  # 100 - 50

        u200 = result.filter("user_id = 'u_200'").first()
        assert u200.amount_delta == -150.0  # 50 - 200
        assert u200.min_time_between_tx == 300.0  # 5 min = 300 sec

    def test_output_columns(self, spark: SparkSession):
        """Verify output has exactly the expected columns."""
        data = [
            ("tx_1", "u_100", 50.0, "A", datetime(2025, 6, 15, 10, 0)),
            ("tx_2", "u_100", 100.0, "A", datetime(2025, 6, 15, 10, 10)),
        ]
        df = spark.createDataFrame(data, schema=TRANSACTION_SCHEMA)
        result = compute_batch_velocity_features(df)

        expected_cols = {
            "user_id",
            "avg_time_between_tx",
            "min_time_between_tx",
            "amount_delta",
            "avg_amount_delta",
            "tx_frequency_acceleration",
            "computed_at",
        }
        assert set(result.columns) == expected_cols


# ── Email frequency tests ────────────────────────────────


EMAIL_TX_SCHEMA = StructType(
    [
        StructField("user_id", StringType(), nullable=False),
        StructField("email", StringType(), nullable=False),
        StructField("timestamp", TimestampType(), nullable=False),
    ]
)


@pytest.mark.integration
class TestBatchEmailFrequency:
    def test_counts_per_email(self, spark: SparkSession):
        """Two users sharing an email should see each other's transactions in email counts."""
        now = datetime(2025, 6, 15, 12, 0)
        data = [
            # u_100 and u_200 share the same email
            ("u_100", "shared@test.com", now),
            ("u_100", "shared@test.com", now - timedelta(hours=12)),
            ("u_200", "shared@test.com", now - timedelta(hours=6)),
            # u_300 has a different email
            ("u_300", "solo@test.com", now),
        ]
        df = spark.createDataFrame(data, schema=EMAIL_TX_SCHEMA)
        result = compute_batch_email_frequency(df)

        # u_100's latest row should see 3 transactions for shared@test.com in 1d
        u100 = result.filter("user_id = 'u_100'").first()
        assert u100.email_tx_count_1d == 3
        assert u100.email_tx_count_7d == 3

        # u_300 should see only their own transaction
        u300 = result.filter("user_id = 'u_300'").first()
        assert u300.email_tx_count_1d == 1

    def test_lookback_windows(self, spark: SparkSession):
        """Transactions at different ages should fall into correct lookback windows."""
        now = datetime(2025, 6, 15, 12, 0)
        data = [
            ("u_100", "test@test.com", now),                            # within 1d
            ("u_100", "test@test.com", now - timedelta(hours=36)),      # within 2d, not 1d
            ("u_100", "test@test.com", now - timedelta(days=2, hours=12)),  # within 3d, not 2d
            ("u_100", "test@test.com", now - timedelta(days=4)),        # within 5d, not 3d
            ("u_100", "test@test.com", now - timedelta(days=6)),        # within 7d, not 5d
        ]
        df = spark.createDataFrame(data, schema=EMAIL_TX_SCHEMA)
        result = compute_batch_email_frequency(df)

        row = result.filter("user_id = 'u_100'").first()
        assert row.email_tx_count_1d == 1
        assert row.email_tx_count_2d == 2
        assert row.email_tx_count_3d == 3
        assert row.email_tx_count_5d == 4
        assert row.email_tx_count_7d == 5

    def test_single_transaction(self, spark: SparkSession):
        """Single transaction should have count 1 for all windows."""
        data = [
            ("u_100", "test@test.com", datetime(2025, 6, 15, 12, 0)),
        ]
        df = spark.createDataFrame(data, schema=EMAIL_TX_SCHEMA)
        result = compute_batch_email_frequency(df)

        row = result.filter("user_id = 'u_100'").first()
        assert row.email_tx_count_1d == 1
        assert row.email_tx_count_2d == 1
        assert row.email_tx_count_3d == 1
        assert row.email_tx_count_5d == 1
        assert row.email_tx_count_7d == 1

    def test_output_columns(self, spark: SparkSession):
        """Verify output has user_id + all 5 email count columns."""
        data = [
            ("u_100", "test@test.com", datetime(2025, 6, 15, 12, 0)),
        ]
        df = spark.createDataFrame(data, schema=EMAIL_TX_SCHEMA)
        result = compute_batch_email_frequency(df)

        expected_cols = {
            "user_id",
            "email_tx_count_1d",
            "email_tx_count_2d",
            "email_tx_count_3d",
            "email_tx_count_5d",
            "email_tx_count_7d",
        }
        assert set(result.columns) == expected_cols
