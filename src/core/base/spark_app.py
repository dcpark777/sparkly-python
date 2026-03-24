"""Base class for all Spark applications.

Mirrors the Scala SparkApp[T] from sparkly core, providing a structured
pipeline pattern: read_input -> pre_process -> compute -> write_output -> post_process.
"""

from abc import ABC, abstractmethod

from pyspark.sql import DataFrame, SparkSession

from src.core.utils.config import JobConfig
from src.core.utils.logging import get_logger
from src.core.utils.spark_session import get_spark_session


class SparkApp(ABC):
    """Base class for all Spark applications.

    Subclasses must implement ``read_input`` and ``write_output``.
    Override ``pre_process``, ``compute``, and ``post_process`` as needed.

    Usage::

        class MyJob(SparkApp):
            def read_input(self) -> DataFrame:
                return self.spark.read.format("delta").load(self.config.source_path)

            def compute(self, df: DataFrame) -> DataFrame:
                return df.filter(df["status"] == "active")

            def write_output(self, df: DataFrame) -> None:
                df.write.format("delta").save(self.config.target_path)

        MyJob(config).run()
    """

    def __init__(self, config: JobConfig) -> None:
        self.config = config
        self.logger = get_logger(self.__class__.__name__)
        self._spark: SparkSession | None = None

    @property
    def spark(self) -> SparkSession:
        """Lazy SparkSession, created on first access."""
        if self._spark is None:
            self._spark = self.create_spark_session()
        return self._spark

    def create_spark_session(self) -> SparkSession:
        """Create or retrieve a SparkSession. Override to customize."""
        return get_spark_session(self.config.job_name, self.config.env)

    @abstractmethod
    def read_input(self) -> DataFrame:
        """Read input data. Must be implemented by subclasses."""
        ...

    def pre_process(self, df: DataFrame) -> DataFrame:
        """Preprocess input data. Default: passthrough."""
        return df

    def compute(self, df: DataFrame) -> DataFrame:
        """Core transformation logic. Default: passthrough."""
        return df

    @abstractmethod
    def write_output(self, df: DataFrame) -> None:
        """Write output data. Must be implemented by subclasses."""
        ...

    def post_process(self, df: DataFrame) -> None:
        """Post-processing hook. Default: no-op."""

    def run_all(self) -> None:
        """Execute the full pipeline."""
        self.logger.info("Starting %s", self.config.job_name)
        input_df = self.read_input()
        preprocessed = self.pre_process(input_df)
        computed = self.compute(preprocessed)
        self.write_output(computed)
        self.post_process(computed)
        self.logger.info("Completed %s", self.config.job_name)

    def run(self) -> None:
        """Entry point. Runs the pipeline."""
        self.run_all()
