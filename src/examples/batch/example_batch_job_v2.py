"""Example batch job using SparkBatchJob base class.

Demonstrates pluggable I/O with DeltaBatchSource and DeltaBatchSink.

Usage:
    Local:  python -m src.examples.batch.example_batch_job_v2 --config conf/dev/example_batch.yaml
    Databricks: configured via job parameters
"""

from typing import override

from pyspark.sql import DataFrame

from src.core.base import SparkBatchJob
from src.core.io import DeltaBatchSink, DeltaBatchSource
from src.core.transformations.example_transforms import add_processing_timestamp, deduplicate_by_key


class ExampleBatchJob(SparkBatchJob):
    """Read events from Delta, deduplicate, and write back to Delta."""

    @override
    def compute(self, df: DataFrame) -> DataFrame:
        df = deduplicate_by_key(df, key_columns=["event_id"], order_column="event_timestamp")
        return add_processing_timestamp(df)


def main() -> None:
    import argparse

    from src.core.utils.config import load_config

    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True, help="Path to YAML config file")
    args = parser.parse_args()

    config = load_config(args.config)
    ExampleBatchJob(
        config,
        input_source=DeltaBatchSource(config.source_path),
        output_sink=DeltaBatchSink(config.target_path, options={"overwriteSchema": "true"}),
    ).run()


if __name__ == "__main__":
    main()
