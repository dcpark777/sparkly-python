"""OutputSink protocol for pluggable streaming output handling.

Mirrors the Scala OutputSink[O] trait from sparkly core.

This module uses Python's ``Protocol`` (PEP 544) to define a structural
interface for streaming output sinks. Unlike abstract base classes,
Protocol enables **structural subtyping** (duck typing with type-checker
support) — any class that implements a matching ``write`` method is
considered an ``OutputSink``, with no inheritance required.

The ``@runtime_checkable`` decorator additionally allows ``isinstance()``
checks at runtime, so you can verify conformance dynamically::

    sink = ConsoleSink()
    assert isinstance(sink, OutputSink)  # True — duck typing at work

Usage with SparkStreamingJob
----------------------------
Pass an ``OutputSink`` to the streaming job constructor to override the
default Delta write behavior::

    job = MyStreamingJob(config, output_sink=ConsoleSink())
    job.run()

If no sink is provided, ``SparkStreamingJob`` falls back to writing
Delta format to ``config.target_path``.
"""

from typing import Protocol, runtime_checkable

from pyspark.sql import DataFrame
from pyspark.sql.streaming import StreamingQuery


@runtime_checkable
class OutputSink(Protocol):
    """Protocol for streaming output sinks.

    Implementations define how streaming DataFrames are written.
    Uses structural subtyping — any class with a matching ``write``
    method satisfies this protocol without explicit inheritance.

    Implementing a custom sink
    --------------------------
    Just define a class with a ``write`` method matching this signature.
    No need to inherit from ``OutputSink``::

        class ConsoleSink:
            \"\"\"Prints streaming output to the console (useful for debugging).\"\"\"

            def write(self, df: DataFrame, trigger: dict | None = None) -> StreamingQuery:
                writer = df.writeStream.format("console").outputMode("append")
                if trigger and "processingTime" in trigger:
                    writer = writer.trigger(processingTime=trigger["processingTime"])
                else:
                    writer = writer.trigger(availableNow=True)
                return writer.start()

        class KafkaSink:
            \"\"\"Writes streaming output to a Kafka topic.\"\"\"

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

    Plugging into a streaming job::

        job = MyStreamingJob(config, output_sink=KafkaSink("localhost:9092", "events"))
        job.run()
    """

    def write(self, df: DataFrame, trigger: dict | None = None) -> StreamingQuery:
        """Write a streaming DataFrame and return the StreamingQuery.

        Args:
            df: The streaming DataFrame to write.
            trigger: Optional trigger config, e.g. ``{"processingTime": "10 seconds"}``
                     or ``{"availableNow": True}``.

        Returns:
            The active ``StreamingQuery`` handle, used by ``SparkStreamingJob``
            for lifecycle management (await, stop).
        """
        ...
