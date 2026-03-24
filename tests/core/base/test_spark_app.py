"""Tests for SparkApp base class."""

import pytest
from pyspark.sql import DataFrame, SparkSession

from src.core.base.spark_app import SparkApp
from src.core.utils.config import JobConfig


class _RecordingApp(SparkApp):
    """Concrete SparkApp that records method calls for testing."""

    def __init__(self, config: JobConfig, spark_session: SparkSession) -> None:
        super().__init__(config)
        self._spark = spark_session
        self.calls: list[str] = []

    def read_input(self) -> DataFrame:
        self.calls.append("read_input")
        return self.spark.createDataFrame([("a", 1), ("b", 2)], ["id", "value"])

    def pre_process(self, df: DataFrame) -> DataFrame:
        self.calls.append("pre_process")
        return df

    def compute(self, df: DataFrame) -> DataFrame:
        self.calls.append("compute")
        return df

    def write_output(self, df: DataFrame) -> None:
        self.calls.append("write_output")

    def post_process(self, df: DataFrame) -> None:
        self.calls.append("post_process")


@pytest.fixture
def config() -> JobConfig:
    return JobConfig(job_name="test_app", env="local", source_path="/tmp/in", target_path="/tmp/out")


@pytest.mark.integration
class TestSparkAppPipeline:
    def test_run_all_calls_methods_in_order(self, spark: SparkSession, config: JobConfig) -> None:
        app = _RecordingApp(config, spark)
        app.run_all()
        assert app.calls == ["read_input", "pre_process", "compute", "write_output", "post_process"]

    def test_run_executes_pipeline(self, spark: SparkSession, config: JobConfig) -> None:
        app = _RecordingApp(config, spark)
        app.run()
        assert "read_input" in app.calls
        assert "write_output" in app.calls

    def test_default_hooks_are_passthrough(self, spark: SparkSession, config: JobConfig) -> None:
        """pre_process and compute default to passthrough, post_process is no-op."""

        class _MinimalApp(SparkApp):
            def read_input(self) -> DataFrame:
                return spark.createDataFrame([("x",)], ["col"])

            def write_output(self, df: DataFrame) -> None:
                pass

        app = _MinimalApp(config)
        app._spark = spark
        app.run_all()  # Should not raise

    def test_spark_property_returns_session(self, spark: SparkSession, config: JobConfig) -> None:
        app = _RecordingApp(config, spark)
        assert app.spark is spark
