"""Base class for batch Spark jobs.

Pipeline: read_input -> pre_process -> compute -> write_output -> post_process
"""

import time
from abc import abstractmethod
from typing import Any

from pyspark.sql import DataFrame

from src.core.base.spark_app import SparkApp
from src.core.io import InputSource, OutputSink
from src.core.utils.config import JobConfig


class SparkBatchJob(SparkApp):
    """Base class for batch Spark jobs.

    Subclasses must implement ``compute``. Input and output can be
    configured via pluggable ``InputSource``/``OutputSink``, or by
    overriding ``read_input``/``write_output``.

    Usage::

        class MyBatchJob(SparkBatchJob):
            def compute(self, df: DataFrame) -> DataFrame:
                return df.filter(df["status"] == "active")

        # With pluggable I/O:
        MyBatchJob(config, input_source=DeltaBatchSource(path), output_sink=DeltaBatchSink(path)).run()

        # Or with overrides:
        class MyBatchJob(SparkBatchJob):
            def read_input(self) -> DataFrame:
                return self.spark.read.format("delta").load(self.config.source_path)

            def compute(self, df: DataFrame) -> DataFrame:
                return df.filter(df["status"] == "active")

        MyBatchJob(config).run()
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

    def read_input(self) -> DataFrame:
        """Read batch input data.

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
        """Core batch transformation logic. Must be implemented."""
        ...

    def write_output(self, df: DataFrame) -> None:
        """Write batch output.

        Delegates to ``output_sink`` if provided. Otherwise writes
        Delta format with overwrite mode to ``config.target_path``.
        """
        if self.output_sink is not None:
            self.output_sink.write(df)
            return
        df.write.format("delta").mode("overwrite").save(self.config.target_path)

    def post_process(self, df: DataFrame) -> None:
        """Post-processing hook. Default: no-op."""

    def setup(self) -> None:
        """Run before the pipeline. Override for initialization logic."""

    def cleanup(self) -> None:
        """Run after the pipeline (in finally block). Override for teardown logic."""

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
        """Execute the full batch pipeline."""
        self.logger.info("Starting %s", self.config.job_name)
        start = time.monotonic()

        input_df = self._run_stage("read_input", self.read_input)
        preprocessed = self._run_stage("pre_process", self.pre_process, input_df)
        computed = self._run_stage("compute", self.compute, preprocessed)
        self._run_stage("write_output", self.write_output, computed)
        self._run_stage("post_process", self.post_process, computed)

        total = time.monotonic() - start
        self.logger.info("Completed %s in %.2fs", self.config.job_name, total)

    def run(self) -> None:
        """Entry point. Runs setup, pipeline, and cleanup."""
        self.setup()
        try:
            self.run_all()
        finally:
            self.cleanup()
