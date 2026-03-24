"""Streaming monitoring job for ML model inference logs.

Reads inference log events from Delta (structured streaming), computes
configured monitoring metrics over configurable time windows, and writes
results to a Delta table.

Usage:
    Local:  python -m src.monitoring.streaming.monitoring_streaming_job --config conf/dev/monitoring_streaming.yaml
    Databricks: configured via job parameters
"""

from typing import override

from pyspark.sql import DataFrame

# Ensure all metrics are registered
import src.monitoring.metrics  # noqa: F401
from src.core.base import SparkStreamingJob
from src.core.utils.config import JobConfig
from src.monitoring.config import parse_monitoring_config
from src.monitoring.metrics.registry import get_metrics
from src.monitoring.transformations import apply_metrics_streaming


class MonitoringStreamingJob(SparkStreamingJob):
    """Streaming job that computes monitoring metrics from inference logs."""

    def __init__(self, config: JobConfig, output_sink=None) -> None:
        super().__init__(config, output_sink)
        self.monitoring_config = parse_monitoring_config(config)
        self._enabled_configs = [m for m in self.monitoring_config.metrics if m.enabled]
        self.metrics = get_metrics([m.name for m in self._enabled_configs])

    @override
    def read_input(self) -> DataFrame:
        self.logger.info("Starting inference log stream from %s", self.config.source_path)
        return self.spark.readStream.format("delta").load(self.config.source_path)

    @override
    def compute(self, df: DataFrame) -> DataFrame:
        self.logger.info(
            "Computing %d metrics: %s",
            len(self.metrics),
            [m.name() for m in self.metrics],
        )
        return apply_metrics_streaming(df, self.metrics, self._enabled_configs, self.monitoring_config)

    @override
    def get_trigger(self) -> dict:
        return {"processingTime": "60 seconds"}


def main() -> None:
    import argparse

    from src.core.utils.config import load_config

    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True, help="Path to YAML config file")
    args = parser.parse_args()

    config = load_config(args.config)
    MonitoringStreamingJob(config).run()


if __name__ == "__main__":
    main()
