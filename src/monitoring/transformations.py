"""Monitoring transformations.

Pure functions: DataFrame in, DataFrame out. Used by both batch and
streaming jobs to apply configured metrics and union the results.
"""

from functools import reduce

from pyspark.sql import DataFrame

from src.monitoring.config import MetricConfig, MonitoringConfig
from src.monitoring.metrics.base import MetricPlugin


def apply_metrics_streaming(
    df: DataFrame,
    metrics: list[MetricPlugin],
    metric_configs: list[MetricConfig],
    monitoring_config: MonitoringConfig,
) -> DataFrame:
    """Apply all enabled metrics to a streaming inference log DataFrame.

    Each metric produces a DataFrame with MonitoringResult columns.
    Results are unioned into a single output DataFrame.
    """
    params_by_name = {mc.name: mc.params for mc in metric_configs}
    window = monitoring_config.window

    results = [
        m.compute(
            df,
            window_duration=window.duration,
            slide_duration=window.slide,
            watermark=window.watermark,
            params=params_by_name.get(m.name(), {}),
        )
        for m in metrics
    ]
    return reduce(DataFrame.unionByName, results)


def apply_metrics_batch(
    df: DataFrame,
    metrics: list[MetricPlugin],
    metric_configs: list[MetricConfig],
    monitoring_config: MonitoringConfig,
) -> DataFrame:
    """Apply all enabled metrics to a batch inference log DataFrame.

    Same as ``apply_metrics_streaming`` but calls ``compute_batch``
    (no watermark).
    """
    params_by_name = {mc.name: mc.params for mc in metric_configs}
    window = monitoring_config.window

    results = [
        m.compute_batch(
            df,
            window_duration=window.duration,
            slide_duration=window.slide,
            params=params_by_name.get(m.name(), {}),
        )
        for m in metrics
    ]
    return reduce(DataFrame.unionByName, results)
