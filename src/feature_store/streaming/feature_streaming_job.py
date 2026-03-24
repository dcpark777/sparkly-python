"""Streaming feature computation job.

Reads transaction events from Delta, computes rolling user features
(1-hour and 24-hour windows), and writes to a feature store table.

Usage:
    Local:  python -m src.feature_store.streaming.feature_streaming_job --config conf/dev/feature_store_streaming.yaml
    Databricks: configured via job parameters
"""

from typing import override

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.core.base import SparkStreamingJob
from src.feature_store.transformations import compute_daily_features, compute_hourly_features


class FeatureStreamingJob(SparkStreamingJob):
    """Compute streaming transaction features per user.

    Reads raw transaction events, computes 1-hour and 24-hour
    aggregations, and writes the combined feature set to Delta.
    """

    @override
    def read_input(self) -> DataFrame:
        self.logger.info("Starting transaction stream from %s", self.config.source_path)
        return self.spark.readStream.format("delta").load(self.config.source_path)

    @override
    def compute(self, df: DataFrame) -> DataFrame:
        hourly = compute_hourly_features(df)
        daily = compute_daily_features(df)

        # Join hourly and daily features on user_id and overlapping window
        features = (
            hourly.alias("h")
            .join(
                daily.alias("d"),
                on=F.col("h.user_id") == F.col("d.user_id"),
                how="inner",
            )
            .select(
                F.col("h.user_id"),
                F.col("h.tx_count_1h"),
                F.col("h.tx_amount_sum_1h"),
                F.col("d.tx_amount_avg_24h"),
                F.col("d.unique_merchants_24h").cast("int"),
                F.col("d.max_amount_24h"),
                F.current_timestamp().alias("computed_at"),
            )
        )

        return features

    @override
    def get_trigger(self) -> dict:
        return {"processingTime": "30 seconds"}


def main() -> None:
    import argparse

    from src.core.utils.config import load_config

    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True, help="Path to YAML config file")
    args = parser.parse_args()

    config = load_config(args.config)
    FeatureStreamingJob(config).run()


if __name__ == "__main__":
    main()
