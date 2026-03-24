"""Tests for SparkStreamingJob base class."""

import os
import shutil
import tempfile

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming import StreamingQuery

from src.core.base.spark_streaming_job import SparkStreamingJob
from src.core.utils.config import JobConfig


@pytest.fixture
def tmp_dirs():
    base = tempfile.mkdtemp()
    target = os.path.join(base, "target")
    checkpoint = os.path.join(base, "checkpoint")
    yield target, checkpoint
    shutil.rmtree(base, ignore_errors=True)


@pytest.fixture
def config(tmp_dirs) -> JobConfig:
    target, checkpoint = tmp_dirs
    return JobConfig(
        job_name="test_streaming",
        env="local",
        source_path="/tmp/unused",
        target_path=target,
        checkpoint_path=checkpoint,
    )


class _TestStreamingJob(SparkStreamingJob):
    """Concrete streaming job using rate source and parquet output for testing."""

    def __init__(self, config: JobConfig, spark_session: SparkSession) -> None:
        super().__init__(config)
        self._spark = spark_session

    def read_input(self) -> DataFrame:
        return self.spark.readStream.format("rate").option("rowsPerSecond", "10").load()

    def compute(self, df: DataFrame) -> DataFrame:
        return df

    def write_output(self, df: DataFrame) -> StreamingQuery:
        """Write using parquet to avoid Delta jar dependency in tests."""
        return (
            df.writeStream.format("parquet")
            .outputMode("append")
            .option("checkpointLocation", self.config.checkpoint_path)
            .trigger(availableNow=True)
            .start(self.config.target_path)
        )


@pytest.mark.integration
@pytest.mark.slow
class TestSparkStreamingJobPipeline:
    def test_streaming_job_runs_and_terminates(self, spark: SparkSession, config: JobConfig) -> None:
        job = _TestStreamingJob(config, spark)
        job.run()
        assert job._streaming_query is not None
        assert not job._streaming_query.isActive

    def test_post_process_called(self, spark: SparkSession, config: JobConfig) -> None:
        post_processed: list[bool] = []

        class _PostProcessJob(_TestStreamingJob):
            def post_process(self, query: StreamingQuery) -> None:
                post_processed.append(True)

        job = _PostProcessJob(config, spark)
        job.run()
        assert post_processed == [True]

    def test_stop_is_safe_when_no_query(self, spark: SparkSession, config: JobConfig) -> None:
        """stop() should not raise when no query has been started."""
        job = _TestStreamingJob(config, spark)
        job.stop()  # Should not raise

    def test_pluggable_input_source(self, spark: SparkSession, config: JobConfig) -> None:
        """Job can use an InputSource instead of overriding read_input."""

        class _RateSource:
            def read(self, spark_session):
                return spark_session.readStream.format("rate").option("rowsPerSecond", "10").load()

        class _SourceJob(SparkStreamingJob):
            def compute(self, df):
                return df

            def write_output(self, df):
                return (
                    df.writeStream.format("parquet")
                    .outputMode("append")
                    .option("checkpointLocation", self.config.checkpoint_path)
                    .trigger(availableNow=True)
                    .start(self.config.target_path)
                )

        job = _SourceJob(config, input_source=_RateSource())
        job._spark = spark
        job.run()
        assert job._streaming_query is not None

    def test_no_source_no_override_raises(self, spark: SparkSession, config: JobConfig) -> None:
        """Job without InputSource or read_input override raises NotImplementedError."""

        class _NoReadJob(SparkStreamingJob):
            def compute(self, df):
                return df

        job = _NoReadJob(config)
        job._spark = spark
        with pytest.raises(NotImplementedError):
            job.run()
