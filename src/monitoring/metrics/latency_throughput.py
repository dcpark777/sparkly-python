"""Latency & throughput monitoring metric.

Computes percentile latencies (p50/p95/p99) and request count per window.
"""

from typing import override

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.monitoring.metrics.base import MetricPlugin
from src.monitoring.metrics.registry import register_metric

_DEFAULT_LATENCY_COLUMN = "latency_ms"
_DEFAULT_PERCENTILES = [0.5, 0.95, 0.99]


@register_metric
class LatencyThroughputMetric(MetricPlugin):
    @override
    def name(self) -> str:
        return "latency_throughput"

    @override
    def compute(
        self,
        df: DataFrame,
        window_duration: str,
        slide_duration: str,
        watermark: str,
        params: dict,
    ) -> DataFrame:
        latency_col = params.get("latency_column", _DEFAULT_LATENCY_COLUMN)
        percentiles = params.get("percentiles", _DEFAULT_PERCENTILES)

        windowed = (
            df.withWatermark("timestamp", watermark)
            .groupBy(
                F.col("model_name"),
                F.col("model_version"),
                F.window("timestamp", window_duration, slide_duration),
            )
            .agg(
                F.count("*").alias("request_count"),
                F.avg(latency_col).alias("avg_latency"),
                *[
                    F.percentile_approx(latency_col, float(p)).alias(f"p{int(p * 100)}")
                    for p in percentiles
                ],
            )
        )

        # Build details JSON with all computed stats
        detail_cols = ["request_count", "avg_latency"] + [f"p{int(p * 100)}" for p in percentiles]

        return windowed.select(
            "model_name",
            "model_version",
            F.lit("latency_throughput").alias("metric_name"),
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            F.col(f"p{int(percentiles[-1] * 100)}").cast("double").alias("metric_value"),
            F.lit(None).cast("map<string,string>").alias("dimensions"),
            F.to_json(F.struct(*detail_cols)).alias("details"),
            F.current_timestamp().alias("computed_at"),
        )

    @override
    def compute_batch(
        self,
        df: DataFrame,
        window_duration: str,
        slide_duration: str,
        params: dict,
    ) -> DataFrame:
        latency_col = params.get("latency_column", _DEFAULT_LATENCY_COLUMN)
        percentiles = params.get("percentiles", _DEFAULT_PERCENTILES)

        windowed = df.groupBy(
            F.col("model_name"),
            F.col("model_version"),
            F.window("timestamp", window_duration, slide_duration),
        ).agg(
            F.count("*").alias("request_count"),
            F.avg(latency_col).alias("avg_latency"),
            *[
                F.percentile_approx(latency_col, float(p)).alias(f"p{int(p * 100)}")
                for p in percentiles
            ],
        )

        detail_cols = ["request_count", "avg_latency"] + [f"p{int(p * 100)}" for p in percentiles]

        return windowed.select(
            "model_name",
            "model_version",
            F.lit("latency_throughput").alias("metric_name"),
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            F.col(f"p{int(percentiles[-1] * 100)}").cast("double").alias("metric_value"),
            F.lit(None).cast("map<string,string>").alias("dimensions"),
            F.to_json(F.struct(*detail_cols)).alias("details"),
            F.current_timestamp().alias("computed_at"),
        )
