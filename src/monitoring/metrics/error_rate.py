"""Error rate monitoring metric.

Tracks error counts, null prediction counts, total requests, and
error rate per window.
"""

from typing import override

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.monitoring.metrics.base import MetricPlugin
from src.monitoring.metrics.registry import register_metric

_DEFAULT_ERROR_COLUMN = "error_code"
_DEFAULT_PREDICTION_COLUMN = "prediction"


@register_metric
class ErrorRateMetric(MetricPlugin):
    @override
    def name(self) -> str:
        return "error_rate"

    def _build_agg(self, params: dict) -> tuple[str, str, list]:
        error_col = params.get("error_column", _DEFAULT_ERROR_COLUMN)
        pred_col = params.get("null_prediction_column", _DEFAULT_PREDICTION_COLUMN)
        aggs = [
            F.count("*").alias("total_count"),
            F.sum(F.when(F.col(error_col).isNotNull(), 1).otherwise(0)).alias("error_count"),
            F.sum(F.when(F.col(pred_col).isNull(), 1).otherwise(0)).alias("null_prediction_count"),
        ]
        return error_col, pred_col, aggs

    def _format_output(self, windowed: DataFrame) -> DataFrame:
        return windowed.withColumn(
            "error_rate",
            F.when(F.col("total_count") > 0, F.col("error_count") / F.col("total_count")).otherwise(0.0),
        ).select(
            "model_name",
            "model_version",
            F.lit("error_rate").alias("metric_name"),
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            F.col("error_rate").cast("double").alias("metric_value"),
            F.lit(None).cast("map<string,string>").alias("dimensions"),
            F.to_json(F.struct("total_count", "error_count", "null_prediction_count", "error_rate")).alias("details"),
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
        _, _, aggs = self._build_agg(params)

        windowed = (
            df.withWatermark("timestamp", watermark)
            .groupBy(
                F.col("model_name"),
                F.col("model_version"),
                F.window("timestamp", window_duration, slide_duration),
            )
            .agg(*aggs)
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
        _, _, aggs = self._build_agg(params)

        windowed = df.groupBy(
            F.col("model_name"),
            F.col("model_version"),
            F.window("timestamp", window_duration, slide_duration),
        ).agg(*aggs)
        return self._format_output(windowed)
