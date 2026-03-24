"""Base class for streaming Spark jobs.

Pipeline: read_input -> pre_process -> compute -> write_output -> post_process
"""

import time
from abc import abstractmethod
from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql.streaming import StreamingQuery

from src.core.base.spark_app import SparkApp
from src.core.io import InputSource, OutputSink
from src.core.utils.config import JobConfig


class SparkStreamingJob(SparkApp):
    """Base class for streaming Spark jobs.

    Subclasses must implement ``compute``. Input and output can be
    configured via pluggable ``InputSource``/``OutputSink``, or by
    overriding ``read_input``/``write_output``.

    Usage::

        class MyStreamingJob(SparkStreamingJob):
            def compute(self, df: DataFrame) -> DataFrame:
                return df.filter(df["status"] == "active")

        # With pluggable I/O:
        MyStreamingJob(
            config,
            input_source=DeltaStreamingSource(path),
            output_sink=DeltaStreamingSink(path, checkpoint_path),
        ).run()

        # Or with overrides:
        class MyStreamingJob(SparkStreamingJob):
            def read_input(self) -> DataFrame:
                return self.spark.readStream.format("delta").load(self.config.source_path)

            def compute(self, df: DataFrame) -> DataFrame:
                return df.filter(df["status"] == "active")

        MyStreamingJob(config).run()
    """

    def __init__(
        self,
        config: JobConfig,
        input_source: InputSource | None = None,
        output_sink: OutputSink | None = None,
        log_row_counts: bool = False,
    ) -> None:
        super().__init__(config)
        if input_source is not None and not isinstance(input_source, InputSource):
            raise TypeError(
                f"{type(input_source).__name__} does not satisfy the InputSource protocol "
                f"(missing or incompatible 'read' method)"
            )
        if output_sink is not None and not isinstance(output_sink, OutputSink):
            raise TypeError(
                f"{type(output_sink).__name__} does not satisfy the OutputSink protocol "
                f"(missing or incompatible 'write' method)"
            )
        self.input_source = input_source
        self.output_sink = output_sink
        self.log_row_counts = log_row_counts
        self._streaming_query: StreamingQuery | None = None

    def read_input(self) -> DataFrame:
        """Read streaming input data.

        Delegates to ``input_source`` if provided. Otherwise, subclasses
        must override this method.
        """
        if self.input_source is not None:
            return self.input_source.read(self.spark)
        raise NotImplementedError("Provide an InputSource or override read_input()")

    def pre_process(self, df: DataFrame) -> DataFrame:
        """Preprocess input data. Default: passthrough."""
        return df

    @abstractmethod
    def compute(self, df: DataFrame) -> DataFrame:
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

    def write_output(self, df: DataFrame) -> StreamingQuery:
        """Write streaming output.

        Delegates to ``output_sink`` if provided. Otherwise writes
        Delta format with append mode to ``config.target_path``.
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

    def post_process(self, query: StreamingQuery) -> None:
        """Post-processing hook after streaming starts. Default: no-op."""

    def setup(self) -> None:
        """Run before the pipeline. Override for initialization logic."""

    def cleanup(self) -> None:
        """Run after the pipeline (in finally block). Override for teardown logic."""

    def await_termination(self, timeout: float | None = None) -> None:
        """Wait for the streaming query to finish."""
        if self._streaming_query is not None:
            self._streaming_query.awaitTermination(timeout)

    def stop(self) -> None:
        """Stop the streaming query."""
        if self._streaming_query is not None and self._streaming_query.isActive:
            self._streaming_query.stop()

    def _run_stage(self, name: str, fn: Any, *args: Any) -> Any:
        """Execute a pipeline stage with error logging and optional metrics."""
        try:
            start = time.monotonic()
            result = fn(*args)
            elapsed = time.monotonic() - start
            if self.log_row_counts and isinstance(result, DataFrame) and not result.isStreaming:
                self.logger.info("%s: %d rows (%.2fs)", name, result.count(), elapsed)
            else:
                self.logger.info("%s: %.2fs", name, elapsed)
            return result
        except Exception:
            self.logger.exception("Failed during %s", name)
            raise

    def run_all(self) -> None:
        """Execute the full streaming pipeline."""
        self.logger.info("Starting %s", self.config.job_name)
        start = time.monotonic()

        input_df = self._run_stage("read_input", self.read_input)
        preprocessed = self._run_stage("pre_process", self.pre_process, input_df)
        computed = self._run_stage("compute", self.compute, preprocessed)
        self._streaming_query = self._run_stage("write_output", self.write_output, computed)
        if self._streaming_query is not None:
            self._run_stage("post_process", self.post_process, self._streaming_query)

        total = time.monotonic() - start
        self.logger.info("Completed %s in %.2fs", self.config.job_name, total)

    def run(self) -> None:
        """Entry point with streaming lifecycle management."""
        self.setup()
        try:
            self.run_all()
            self.await_termination()
        finally:
            self.stop()
            self.cleanup()
