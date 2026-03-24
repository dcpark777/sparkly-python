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

    def compute_batch(self, df: DataFrame) -> DataFrame:
        return df.filter(df["value"] > 1)

    def write_batch_output(self, df: DataFrame) -> None:
        df.write.mode("overwrite").parquet(self.config.target_path)


@pytest.mark.integration
class TestSparkBatchJobPipeline:
    def test_pipeline_executes_compute_batch(self, spark: SparkSession, config: JobConfig) -> None:
        job = _TestBatchJob(config, spark)
        job.run()

        result = spark.read.parquet(config.target_path)
        expected = spark.createDataFrame([("b", 2), ("c", 3)], SCHEMA)
        assert_df_equality(result, expected, ignore_row_order=True)

    def test_custom_write_batch_output(self, spark: SparkSession, config: JobConfig) -> None:
        """Override write_batch_output to use custom logic."""
        written: list[int] = []

        class _CustomWriteJob(_TestBatchJob):
            def write_batch_output(self, df: DataFrame) -> None:
                written.append(df.count())

        job = _CustomWriteJob(config, spark)
        job.run()
        assert written == [2]  # "b" and "c" after filter

    def test_post_process_batch_called(self, spark: SparkSession, config: JobConfig) -> None:
        post_processed: list[bool] = []

        class _PostProcessJob(_TestBatchJob):
            def post_process_batch(self, df: DataFrame) -> None:
                post_processed.append(True)

        job = _PostProcessJob(config, spark)
        job.run()
        assert post_processed == [True]
