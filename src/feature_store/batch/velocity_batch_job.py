"""Batch velocity feature computation job.

Reads transaction history from Delta, optionally joins with an email
lookup table, and computes velocity features (time gaps, amount deltas,
frequency acceleration, email frequency) writing to a feature store table.

Usage:
    Local:  python -m src.feature_store.batch.velocity_batch_job --config conf/dev/velocity_batch.yaml
    Databricks: configured via job parameters
"""

from typing import override

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.core.base import SparkBatchJob
from src.feature_store.transformations import (
    compute_batch_email_frequency,
    compute_batch_velocity_features,
)


class VelocityBatchJob(SparkBatchJob):
    """Batch job that computes velocity features from transaction history."""

    @override
    def read_input(self) -> DataFrame:
        self.logger.info("Reading transactions from %s", self.config.source_path)
        return self.spark.read.format("delta").load(self.config.source_path)

    @override
    def compute(self, df: DataFrame) -> DataFrame:
        velocity = compute_batch_velocity_features(df)

        email_lookup_path = self.config.extra.get("email_lookup_path")
        if email_lookup_path:
            join_key = self.config.extra.get("email_join_key", "user_id")
            self.logger.info("Joining email lookup from %s on %s", email_lookup_path, join_key)

            email_lookup = self.spark.read.format("delta").load(email_lookup_path)
            with_email = df.join(email_lookup, on=join_key, how="left")
            email_freq = compute_batch_email_frequency(with_email)

            return velocity.join(email_freq, on="user_id", how="left").select(
                "user_id",
                "avg_time_between_tx",
                "min_time_between_tx",
                "amount_delta",
                "avg_amount_delta",
                "tx_frequency_acceleration",
                F.coalesce("email_tx_count_1d", F.lit(0)).cast("long").alias("email_tx_count_1d"),
                F.coalesce("email_tx_count_2d", F.lit(0)).cast("long").alias("email_tx_count_2d"),
                F.coalesce("email_tx_count_3d", F.lit(0)).cast("long").alias("email_tx_count_3d"),
                F.coalesce("email_tx_count_5d", F.lit(0)).cast("long").alias("email_tx_count_5d"),
                F.coalesce("email_tx_count_7d", F.lit(0)).cast("long").alias("email_tx_count_7d"),
                "computed_at",
            )

        # No email lookup configured — fill with zeros
        return velocity.withColumn("email_tx_count_1d", F.lit(0).cast("long")).withColumn(
            "email_tx_count_2d", F.lit(0).cast("long")
        ).withColumn("email_tx_count_3d", F.lit(0).cast("long")).withColumn(
            "email_tx_count_5d", F.lit(0).cast("long")
        ).withColumn("email_tx_count_7d", F.lit(0).cast("long"))


def main() -> None:
    import argparse

    from src.core.utils.config import load_config

    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True, help="Path to YAML config file")
    args = parser.parse_args()

    config = load_config(args.config)
    VelocityBatchJob(config).run()


if __name__ == "__main__":
    main()
