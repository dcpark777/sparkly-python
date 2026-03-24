"""Example streaming job using SparkStreamingJob base class.

Demonstrates pluggable I/O with DeltaStreamingSource and DeltaStreamingSink.

Usage:
    Local:  python -m src.examples.streaming.example_streaming_job_v2 --config conf/dev/example_streaming.yaml
    Databricks: configured via job parameters
"""

from typing import override

from pyspark.sql import DataFrame

from src.core.base import SparkStreamingJob
from src.core.io import DeltaStreamingSink, DeltaStreamingSource
from src.core.transformations.example_transforms import add_processing_timestamp, filter_nulls


class ExampleStreamingJob(SparkStreamingJob):
    """Read events stream from Delta, filter nulls, and write back to Delta."""

    @override
    def compute(self, df: DataFrame) -> DataFrame:
        df = filter_nulls(df, ["event_id", "event_timestamp"])
        return add_processing_timestamp(df)


def main() -> None:
    import argparse

    from src.core.utils.config import load_config

    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True, help="Path to YAML config file")
    args = parser.parse_args()

    config = load_config(args.config)
    ExampleStreamingJob(
        config,
        input_source=DeltaStreamingSource(config.source_path),
        output_sink=DeltaStreamingSink(config.target_path, config.checkpoint_path),
    ).run()


if __name__ == "__main__":
    main()
