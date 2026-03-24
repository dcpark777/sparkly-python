"""Tests for SparkBatchJob base class."""

import os
import shutil
import tempfile

import pytest
from chispa.dataframe_comparer import assert_df_equality
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from src.core.base.spark_batch_job import SparkBatchJob
from src.core.utils.config import JobConfig


@pytest.fixture
def tmp_output_dir():
    path = tempfile.mkdtemp()
    yield path
    shutil.rmtree(path, ignore_errors=True)


@pytest.fixture
def config(tmp_output_dir) -> JobConfig:
    return JobConfig(
        job_name="test_batch",
        env="local",
        source_path="/tmp/unused",
        target_path=os.path.join(tmp_output_dir, "output"),
    )


SCHEMA = StructType(
    [
        StructField("id", StringType()),
        StructField("value", IntegerType()),
    ]
)


class _TestBatchJob(SparkBatchJob):
    """Concrete batch job for testing. Uses parquet to avoid Delta jar dependency."""

    def __init__(self, config: JobConfig, spark_session: SparkSession) -> None:
        super().__init__(config)
        self._spark = spark_session

    def read_input(self) -> DataFrame:
        return self.spark.createDataFrame([("a", 1), ("b", 2), ("c", 3)], SCHEMA)

    def compute(self, df: DataFrame) -> DataFrame:
        return df.filter(df["value"] > 1)

    def write_output(self, df: DataFrame) -> None:
        df.write.mode("overwrite").parquet(self.config.target_path)


@pytest.mark.integration
class TestSparkBatchJobPipeline:
    def test_pipeline_executes_compute(self, spark: SparkSession, config: JobConfig) -> None:
        job = _TestBatchJob(config, spark)
        job.run()

        result = spark.read.parquet(config.target_path)
        expected = spark.createDataFrame([("b", 2), ("c", 3)], SCHEMA)
        assert_df_equality(result, expected, ignore_row_order=True)

    def test_run_all_calls_methods_in_order(self, spark: SparkSession, config: JobConfig) -> None:
        calls: list[str] = []

        class _RecordingJob(SparkBatchJob):
            def __init__(self, config, spark_session):
                super().__init__(config)
                self._spark = spark_session

            def read_input(self):
                calls.append("read_input")
                return self._spark.createDataFrame([("a", 1)], SCHEMA)

            def pre_process(self, df):
                calls.append("pre_process")
                return df

            def compute(self, df):
                calls.append("compute")
                return df

            def write_output(self, df):
                calls.append("write_output")

            def post_process(self, df):
                calls.append("post_process")

        job = _RecordingJob(config, spark)
        job.run_all()
        assert calls == ["read_input", "pre_process", "compute", "write_output", "post_process"]

    def test_custom_write_output(self, spark: SparkSession, config: JobConfig) -> None:
        """Override write_output to use custom logic."""
        written: list[int] = []

        class _CustomWriteJob(_TestBatchJob):
            def write_output(self, df: DataFrame) -> None:
                written.append(df.count())

        job = _CustomWriteJob(config, spark)
        job.run()
        assert written == [2]  # "b" and "c" after filter

    def test_post_process_called(self, spark: SparkSession, config: JobConfig) -> None:
        post_processed: list[bool] = []

        class _PostProcessJob(_TestBatchJob):
            def post_process(self, df: DataFrame) -> None:
                post_processed.append(True)

        job = _PostProcessJob(config, spark)
        job.run()
        assert post_processed == [True]

    def test_pluggable_input_source(self, spark: SparkSession, config: JobConfig) -> None:
        """Job can use an InputSource instead of overriding read_input."""

        class _Source:
            def read(self, spark_session):
                return spark_session.createDataFrame([("x", 10), ("y", 20)], SCHEMA)

        class _SourceJob(SparkBatchJob):
            def compute(self, df):
                return df

            def write_output(self, df):
                pass

        job = _SourceJob(config, input_source=_Source())
        job._spark = spark
        job.run()  # Should not raise

    def test_pluggable_output_sink(self, spark: SparkSession, config: JobConfig) -> None:
        """Job can use an OutputSink instead of overriding write_output."""
        written: list[int] = []

        class _Sink:
            def write(self, df, trigger=None):
                written.append(df.count())

        class _SinkJob(SparkBatchJob):
            def read_input(self):
                return spark.createDataFrame([("a", 1), ("b", 2), ("c", 3)], SCHEMA)

            def compute(self, df):
                return df.filter(df["value"] > 1)

        job = _SinkJob(config, output_sink=_Sink())
        job._spark = spark
        job.run()
        assert written == [2]  # "b" and "c" after filter

    def test_no_source_no_override_raises(self, spark: SparkSession, config: JobConfig) -> None:
        """Job without InputSource or read_input override raises NotImplementedError."""

        class _NoReadJob(SparkBatchJob):
            def compute(self, df):
                return df

        job = _NoReadJob(config)
        job._spark = spark
        with pytest.raises(NotImplementedError):
            job.run()
