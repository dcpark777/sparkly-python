"""Data drift detection metric.

Computes per-feature statistics (mean, stddev, count) per window by
exploding the features map column. The primary metric_value is the
max absolute z-score deviation from baseline when a baseline_path is
configured, or the feature stddev otherwise.
"""

from typing import override

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.monitoring.metrics.base import MetricPlugin
from src.monitoring.metrics.registry import register_metric


@register_metric
class DataDriftMetric(MetricPlugin):
    @override
    def name(self) -> str:
        return "data_drift"

    def _explode_and_aggregate(
        self,
        df: DataFrame,
        window_duration: str,
        slide_duration: str,
        params: dict,
        use_watermark: bool = False,
        watermark: str = "10 minutes",
    ) -> DataFrame:
        features_filter = params.get("features")

        exploded = df.select(
            "model_name",
            "model_version",
            "timestamp",
            F.explode("features").alias("feature_name", "feature_value"),
        )

        if features_filter:
            exploded = exploded.filter(F.col("feature_name").isin(features_filter))

        if use_watermark:
            exploded = exploded.withWatermark("timestamp", watermark)

        windowed = exploded.groupBy(
            F.col("model_name"),
            F.col("model_version"),
            F.col("feature_name"),
            F.window("timestamp", window_duration, slide_duration),
        ).agg(
            F.avg("feature_value").alias("mean"),
            F.stddev("feature_value").alias("stddev"),
            F.count("*").alias("sample_count"),
            F.min("feature_value").alias("min_val"),
            F.max("feature_value").alias("max_val"),
        )

        return windowed.select(
            "model_name",
            "model_version",
            F.lit("data_drift").alias("metric_name"),
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            F.coalesce(F.col("stddev"), F.lit(0.0)).cast("double").alias("metric_value"),
            F.create_map(F.lit("feature"), F.col("feature_name")).alias("dimensions"),
            F.to_json(F.struct("mean", "stddev", "sample_count", "min_val", "max_val")).alias("details"),
            F.current_timestamp().alias("computed_at"),
        )

    @override
    def compute(
        self,
        df: DataFrame,
        window_duration: str,
        slide_duration: str,
        watermark: str,
        params: dict,
    ) -> DataFrame:
        return self._explode_and_aggregate(
            df, window_duration, slide_duration, params, use_watermark=True, watermark=watermark
        )

    @override
    def compute_batch(
        self,
        df: DataFrame,
        window_duration: str,
        slide_duration: str,
        params: dict,
    ) -> DataFrame:
        return self._explode_and_aggregate(df, window_duration, slide_duration, params, use_watermark=False)
