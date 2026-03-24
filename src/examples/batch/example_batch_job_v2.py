"""Example batch job using SparkBatchJob base class.

Equivalent to example_batch_job.py but class-based with the pipeline pattern.

Usage:
    Local:  python -m src.examples.batch.example_batch_job_v2 --config conf/dev/example_batch.yaml
    Databricks: configured via job parameters
"""

from pyspark.sql import DataFrame

from src.core.base import SparkBatchJob
from src.core.transformations.example_transforms import add_processing_timestamp, deduplicate_by_key


class ExampleBatchJob(SparkBatchJob):
    """Read events from Delta, deduplicate, and write back to Delta."""

    def read_input(self) -> DataFrame:
        self.logger.info("Reading from %s", self.config.source_path)
        return self.spark.read.format("delta").load(self.config.source_path)

    def compute_batch(self, df: DataFrame) -> DataFrame:
        df = deduplicate_by_key(df, key_columns=["event_id"], order_column="event_timestamp")
        return add_processing_timestamp(df)

    def write_batch_output(self, df: DataFrame) -> None:
        self.logger.info("Writing to %s", self.config.target_path)
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(self.config.target_path)


def main() -> None:
    import argparse

    from src.core.utils.config import load_config

    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True, help="Path to YAML config file")
    args = parser.parse_args()

    config = load_config(args.config)
    ExampleBatchJob(config).run()


if __name__ == "__main__":
    main()
