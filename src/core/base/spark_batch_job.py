"""Base class for batch Spark jobs.

Mirrors the Scala SparkBatchJob[I, O] from sparkly core. Since PySpark
only has DataFrame (no typed Dataset), all methods work with DataFrame.

Pipeline: read_input -> pre_process -> compute_batch -> write_batch_output -> post_process_batch
"""

from abc import abstractmethod

from pyspark.sql import DataFrame

from src.core.base.spark_app import SparkApp
from src.core.utils.config import JobConfig


class SparkBatchJob(SparkApp):
    """Base class for batch Spark jobs.

    Subclasses must implement ``read_input`` and ``compute_batch``.
    Override ``write_batch_output`` to customize output (default: Delta overwrite).

    Usage::

        class MyBatchJob(SparkBatchJob):
            def read_input(self) -> DataFrame:
                return self.spark.read.format("delta").load(self.config.source_path)

            def compute_batch(self, df: DataFrame) -> DataFrame:
                return df.filter(df["status"] == "active")

        MyBatchJob(config).run()
    """

    def __init__(self, config: JobConfig) -> None:
        super().__init__(config)

    @abstractmethod
    def read_input(self) -> DataFrame:
        """Read batch input data."""
        ...

    @abstractmethod
    def compute_batch(self, df: DataFrame) -> DataFrame:
        """Core batch transformation logic. Must be implemented."""
        ...

    def write_batch_output(self, df: DataFrame) -> None:
        """Write batch output. Default: Delta overwrite to target_path."""
        df.write.format("delta").mode("overwrite").save(self.config.target_path)

    def post_process_batch(self, df: DataFrame) -> None:
        """Post-processing hook for batch. Default: no-op."""

    # -- Wire the SparkApp pipeline to batch-specific methods --

    def compute(self, df: DataFrame) -> DataFrame:
        """Delegates to compute_batch."""
        return self.compute_batch(df)

    def write_output(self, df: DataFrame) -> None:
        """Delegates to write_batch_output."""
        self.write_batch_output(df)

    def post_process(self, df: DataFrame) -> None:
        """Delegates to post_process_batch."""
        self.post_process_batch(df)
