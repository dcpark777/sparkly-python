"""Example structured streaming job: read from source, transform, write to Delta.

Usage:
    Local:  python -m src.examples.streaming.example_streaming_job --config conf/dev/example_streaming.yaml
    Databricks: configured via job parameters
"""

import argparse

from pyspark.sql import DataFrame

from src.core.transformations.example_transforms import add_processing_timestamp, filter_nulls
from src.core.utils.config import JobConfig, load_config
from src.core.utils.logging import get_logger
from src.core.utils.spark_session import get_spark_session

logger = get_logger(__name__)


def process_micro_batch(df: DataFrame, batch_id: int) -> None:
    """Process each micro-batch with transformations."""
    logger.info("Processing micro-batch %d with %d rows", batch_id, df.count())
    df = filter_nulls(df, ["event_id", "event_timestamp"])
    df = add_processing_timestamp(df)
    df.write.format("delta").mode("append").save(df._sparkly_target_path)


def run(config: JobConfig) -> None:
    """Execute the streaming job."""
    spark = get_spark_session(config.job_name, config.env)

    logger.info("Starting stream from %s", config.source_path)
    stream_df = spark.readStream.format("delta").load(config.source_path)

    stream_df = filter_nulls(stream_df, ["event_id", "event_timestamp"])
    stream_df = add_processing_timestamp(stream_df)

    query = (
        stream_df.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", config.checkpoint_path)
        .trigger(availableNow=True)
        .start(config.target_path)
    )

    query.awaitTermination()
    logger.info("Streaming job %s completed", config.job_name)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True, help="Path to YAML config file")
    args = parser.parse_args()

    config = load_config(args.config)
    run(config)


if __name__ == "__main__":
    main()
