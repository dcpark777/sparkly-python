"""Example streaming job using SparkStreamingJob base class.

Equivalent to example_streaming_job.py but class-based with the pipeline pattern.

Usage:
    Local:  python -m src.examples.streaming.example_streaming_job_v2 --config conf/dev/example_streaming.yaml
    Databricks: configured via job parameters
"""

from pyspark.sql import DataFrame

from src.core.base import SparkStreamingJob
from src.core.transformations.example_transforms import add_processing_timestamp, filter_nulls


class ExampleStreamingJob(SparkStreamingJob):
    """Read events stream from Delta, filter nulls, and write back to Delta."""

    def read_input(self) -> DataFrame:
        self.logger.info("Starting stream from %s", self.config.source_path)
        return self.spark.readStream.format("delta").load(self.config.source_path)

    def compute_streaming(self, df: DataFrame) -> DataFrame:
        df = filter_nulls(df, ["event_id", "event_timestamp"])
        return add_processing_timestamp(df)


def main() -> None:
    import argparse

    from src.core.utils.config import load_config

    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True, help="Path to YAML config file")
    args = parser.parse_args()

    config = load_config(args.config)
    ExampleStreamingJob(config).run()


if __name__ == "__main__":
    main()
