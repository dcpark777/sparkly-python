"""InputSource protocol for pluggable input handling.

Uses Python's ``Protocol`` (PEP 544) to define a structural interface
for data sources. Any class that implements a matching ``read`` method
is considered an ``InputSource``, with no inheritance required.

Usage with SparkBatchJob or SparkStreamingJob
---------------------------------------------
Pass an ``InputSource`` to the job constructor to decouple reading
from the job logic::

    source = DeltaBatchSource("/mnt/raw/events")
    job = MyBatchJob(config, input_source=source)
    job.run()

If no source is provided, the job falls back to requiring a
``read_input`` override.
"""

from typing import Protocol, runtime_checkable

from pyspark.sql import DataFrame, SparkSession


@runtime_checkable
class InputSource(Protocol):
    """Protocol for data sources.

    Implementations define how DataFrames are read. Uses structural
    subtyping — any class with a matching ``read`` method satisfies
    this protocol without explicit inheritance.

    Implementing a custom source
    ----------------------------
    Just define a class with a ``read`` method matching this signature::

        class ParquetSource:
            def __init__(self, path: str):
                self.path = path

            def read(self, spark: SparkSession) -> DataFrame:
                return spark.read.parquet(self.path)

        class KafkaStreamingSource:
            def __init__(self, bootstrap_servers: str, topic: str):
                self.bootstrap_servers = bootstrap_servers
                self.topic = topic

            def read(self, spark: SparkSession) -> DataFrame:
                return (
                    spark.readStream.format("kafka")
                    .option("kafka.bootstrap.servers", self.bootstrap_servers)
                    .option("subscribe", self.topic)
                    .load()
                )
    """

    def read(self, spark: SparkSession) -> DataFrame:
        """Read data and return a DataFrame (batch or streaming).

        Args:
            spark: The active SparkSession.

        Returns:
            A DataFrame — either batch or streaming depending on
            the implementation.
        """
        ...
