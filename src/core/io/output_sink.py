"""OutputSink protocol for pluggable output handling.

Uses Python's ``Protocol`` (PEP 544) to define a structural interface
for output sinks. Any class that implements a matching ``write`` method
is considered an ``OutputSink``, with no inheritance required.

Usage with SparkBatchJob or SparkStreamingJob
---------------------------------------------
Pass an ``OutputSink`` to the job constructor to override the default
Delta write behavior::

    sink = DeltaBatchSink("/mnt/curated/events", mode="overwrite")
    job = MyBatchJob(config, output_sink=sink)
    job.run()

If no sink is provided, the job falls back to its default write
behavior or requires a ``write_output`` override.
"""

from typing import Protocol, runtime_checkable

from pyspark.sql import DataFrame
from pyspark.sql.streaming import StreamingQuery


@runtime_checkable
class OutputSink(Protocol):
    """Protocol for output sinks.

    Implementations define how DataFrames are written. Uses structural
    subtyping — any class with a matching ``write`` method satisfies
    this protocol without explicit inheritance.

    Implementing a custom sink
    --------------------------
    Just define a class with a ``write`` method matching this signature::

        class ConsoleSink:
            def write(self, df: DataFrame, trigger: dict | None = None) -> None:
                df.show()

        class KafkaSink:
            def __init__(self, bootstrap_servers: str, topic: str):
                self.bootstrap_servers = bootstrap_servers
                self.topic = topic

            def write(self, df: DataFrame, trigger: dict | None = None) -> StreamingQuery:
                writer = (
                    df.writeStream.format("kafka")
                    .option("kafka.bootstrap.servers", self.bootstrap_servers)
                    .option("topic", self.topic)
                )
                if trigger and "processingTime" in trigger:
                    writer = writer.trigger(processingTime=trigger["processingTime"])
                else:
                    writer = writer.trigger(availableNow=True)
                return writer.start()
    """

    def write(self, df: DataFrame, trigger: dict | None = None) -> StreamingQuery | None:
        """Write a DataFrame.

        Args:
            df: The DataFrame to write (batch or streaming).
            trigger: Optional trigger config for streaming sinks,
                     e.g. ``{"processingTime": "10 seconds"}``.
                     Batch sinks may ignore this parameter.

        Returns:
            A ``StreamingQuery`` handle for streaming sinks, or ``None``
            for batch sinks.
        """
        ...
