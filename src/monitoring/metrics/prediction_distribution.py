"""Prediction distribution monitoring metric.

Tracks prediction value statistics (min, max, mean, stddev, count)
per window for anomaly detection and distribution monitoring.
"""

from typing import override

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.monitoring.metrics.base import MetricPlugin
from src.monitoring.metrics.registry import register_metric

_DEFAULT_PREDICTION_COLUMN = "prediction"


@register_metric
class PredictionDistributionMetric(MetricPlugin):
    @override
    def name(self) -> str:
        return "prediction_distribution"

    def _format_output(self, windowed: DataFrame) -> DataFrame:
        return windowed.select(
            "model_name",
            "model_version",
            F.lit("prediction_distribution").alias("metric_name"),
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            F.col("mean_prediction").cast("double").alias("metric_value"),
            F.lit(None).cast("map<string,string>").alias("dimensions"),
            F.to_json(
                F.struct(
                    "prediction_count",
                    "mean_prediction",
                    "stddev_prediction",
                    "min_prediction",
                    "max_prediction",
                )
            ).alias("details"),
            F.current_timestamp().alias("computed_at"),
        )

    def _build_aggs(self, pred_col: str) -> list:
        return [
            F.count(pred_col).alias("prediction_count"),
            F.avg(pred_col).alias("mean_prediction"),
            F.stddev(pred_col).alias("stddev_prediction"),
            F.min(pred_col).alias("min_prediction"),
            F.max(pred_col).alias("max_prediction"),
        ]

    @override
    def compute(
        self,
        df: DataFrame,
        window_duration: str,
        slide_duration: str,
        watermark: str,
        params: dict,
    ) -> DataFrame:
        pred_col = params.get("prediction_column", _DEFAULT_PREDICTION_COLUMN)

        windowed = (
            df.withWatermark("timestamp", watermark)
            .groupBy(
                F.col("model_name"),
                F.col("model_version"),
                F.window("timestamp", window_duration, slide_duration),
            )
            .agg(*self._build_aggs(pred_col))
        )
        return self._format_output(windowed)

    @override
    def compute_batch(
        self,
        df: DataFrame,
        window_duration: str,
        slide_duration: str,
        params: dict,
    ) -> DataFrame:
        pred_col = params.get("prediction_column", _DEFAULT_PREDICTION_COLUMN)

        windowed = df.groupBy(
            F.col("model_name"),
            F.col("model_version"),
            F.window("timestamp", window_duration, slide_duration),
        ).agg(*self._build_aggs(pred_col))
        return self._format_output(windowed)
