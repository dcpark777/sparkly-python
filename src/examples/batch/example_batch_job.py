"""Example batch job: read, transform, write to Delta.

Usage:
    Local:  python -m src.examples.batch.example_batch_job --config conf/dev/example_batch.yaml
    Databricks: configured via job parameters
"""

import argparse

from src.core.transformations.example_transforms import add_processing_timestamp, deduplicate_by_key
from src.core.utils.config import JobConfig, load_config
from src.core.utils.logging import get_logger
from src.core.utils.spark_session import get_spark_session

logger = get_logger(__name__)


def run(config: JobConfig) -> None:
    """Execute the batch job."""
    spark = get_spark_session(config.job_name, config.env)

    logger.info("Reading from %s", config.source_path)
    df = spark.read.format("delta").load(config.source_path)

    df = deduplicate_by_key(df, key_columns=["event_id"], order_column="event_timestamp")
    df = add_processing_timestamp(df)

    logger.info("Writing to %s", config.target_path)
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(config.target_path)

    logger.info("Batch job %s completed", config.job_name)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True, help="Path to YAML config file")
    args = parser.parse_args()

    config = load_config(args.config)
    run(config)


if __name__ == "__main__":
    main()
