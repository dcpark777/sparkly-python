"""Base class for streaming Spark jobs.

Mirrors the Scala SparkStreamingJob[I, O] from sparkly core.

Pipeline: read_input -> pre_process -> compute_streaming
          -> write_streaming_output -> post_process_streaming
"""

from abc import abstractmethod

from pyspark.sql import DataFrame
from pyspark.sql.streaming import StreamingQuery

from src.core.base.output_sink import OutputSink
from src.core.base.spark_app import SparkApp
from src.core.utils.config import JobConfig


class SparkStreamingJob(SparkApp):
    """Base class for streaming Spark jobs.

    Subclasses must implement ``read_input`` and ``compute_streaming``.
    Optionally provide an ``OutputSink`` for custom output handling.

    Usage::

        class MyStreamingJob(SparkStreamingJob):
            def read_input(self) -> DataFrame:
                return self.spark.readStream.format("delta").load(self.config.source_path)

            def compute_streaming(self, df: DataFrame) -> DataFrame:
                return df.filter(df["status"] == "active")

        MyStreamingJob(config).run()
    """

    def __init__(self, config: JobConfig, output_sink: OutputSink | None = None) -> None:
        super().__init__(config)
        if output_sink is not None and not isinstance(output_sink, OutputSink):
            raise TypeError(
                f"{type(output_sink).__name__} does not satisfy the OutputSink protocol "
                f"(missing or incompatible 'write' method)"
            )
        self.output_sink = output_sink
        self._streaming_query: StreamingQuery | None = None

    @abstractmethod
    def read_input(self) -> DataFrame:
        """Read streaming input (returns a streaming DataFrame)."""
        ...

    @abstractmethod
    def compute_streaming(self, df: DataFrame) -> DataFrame:
        """Core streaming transformation logic. Must be implemented."""
        ...

    def get_trigger(self) -> dict:
        """Trigger configuration. Override to customize.

        Default: ``{"availableNow": True}`` (process all available data, then stop).

        Examples::

            {"processingTime": "10 seconds"}
            {"availableNow": True}
            {"once": True}
        """
        return {"availableNow": True}

    def write_streaming_output(self, df: DataFrame) -> StreamingQuery:
        """Write streaming output.

        Uses ``output_sink`` if provided, otherwise writes Delta to ``target_path``.
        """
        if self.output_sink is not None:
            return self.output_sink.write(df, self.get_trigger())

        trigger = self.get_trigger()
        writer = (
            df.writeStream.format("delta")
            .outputMode("append")
            .option("checkpointLocation", self.config.checkpoint_path)
        )

        if "processingTime" in trigger:
            writer = writer.trigger(processingTime=trigger["processingTime"])
        elif "availableNow" in trigger:
            writer = writer.trigger(availableNow=True)
        elif "once" in trigger:
            writer = writer.trigger(once=True)

        return writer.start(self.config.target_path)

    def post_process_streaming(self, query: StreamingQuery) -> None:
        """Post-processing hook after streaming starts. Default: no-op."""

    def await_termination(self, timeout: float | None = None) -> None:
        """Wait for the streaming query to finish."""
        if self._streaming_query is not None:
            self._streaming_query.awaitTermination(timeout)

    def stop(self) -> None:
        """Stop the streaming query."""
        if self._streaming_query is not None and self._streaming_query.isActive:
            self._streaming_query.stop()

    # -- Wire SparkApp pipeline --

    def compute(self, df: DataFrame) -> DataFrame:
        """Delegates to compute_streaming."""
        return self.compute_streaming(df)

    def write_output(self, df: DataFrame) -> None:
        """Delegates to write_streaming_output."""
        self._streaming_query = self.write_streaming_output(df)

    def post_process(self, df: DataFrame) -> None:
        """Delegates to post_process_streaming."""
        if self._streaming_query is not None:
            self.post_process_streaming(self._streaming_query)

    def run(self) -> None:
        """Entry point with streaming lifecycle management."""
        try:
            self.run_all()
            self.await_termination()
        finally:
            self.stop()
