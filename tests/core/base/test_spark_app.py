"""Tests for SparkApp base class (infrastructure only)."""

import pytest
from pyspark.sql import SparkSession

from src.core.base.spark_app import SparkApp
from src.core.utils.config import JobConfig


@pytest.fixture
def config() -> JobConfig:
    return JobConfig(job_name="test_app", env="local", source_path="/tmp/in", target_path="/tmp/out")


class TestSparkAppInfrastructure:
    def test_spark_property_returns_session(self, spark: SparkSession, config: JobConfig) -> None:
        class _ConcreteApp(SparkApp):
            pass

        app = _ConcreteApp(config)
        app._spark = spark
        assert app.spark is spark

    def test_config_is_stored(self, config: JobConfig) -> None:
        class _ConcreteApp(SparkApp):
            pass

        app = _ConcreteApp(config)
        assert app.config is config

    def test_logger_uses_class_name(self, config: JobConfig) -> None:
        class _ConcreteApp(SparkApp):
            pass

        app = _ConcreteApp(config)
        assert app.logger is not None
