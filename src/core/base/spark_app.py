"""Base class for all Spark applications.

Provides shared infrastructure: SparkSession management, configuration,
and logging. Subclasses (SparkBatchJob, SparkStreamingJob) define the
pipeline pattern for their respective execution modes.
"""

from abc import ABC

from pyspark.sql import SparkSession

from src.core.utils.config import JobConfig
from src.core.utils.logging import get_logger
from src.core.utils.spark_session import get_spark_session


class SparkApp(ABC):
    """Base class providing shared infrastructure for Spark applications.

    Manages SparkSession lifecycle, configuration, and logging.
    Does not define a pipeline — see SparkBatchJob and SparkStreamingJob.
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
