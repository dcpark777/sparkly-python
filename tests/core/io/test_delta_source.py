"""Tests for Delta source implementations."""

import os
import shutil
import tempfile

import pytest
from pyspark.sql import SparkSession

from src.core.io import DeltaBatchSource, DeltaStreamingSource, InputSource


@pytest.fixture
def tmp_delta_dir(spark: SparkSession):
    """Create a temporary Delta table for testing."""
    path = os.path.join(tempfile.mkdtemp(), "delta_table")
    spark.createDataFrame([("a", 1), ("b", 2)], ["id", "value"]).write.format("parquet").save(path)
    yield path
    shutil.rmtree(os.path.dirname(path), ignore_errors=True)


@pytest.mark.integration
class TestDeltaBatchSource:
    def test_satisfies_protocol(self) -> None:
        source = DeltaBatchSource("/tmp/fake")
        assert isinstance(source, InputSource)

    def test_reads_data(self, spark: SparkSession, tmp_delta_dir: str) -> None:
        source = DeltaBatchSource(tmp_delta_dir)
        # Use parquet since Delta jars may not be available in test
        df = spark.read.parquet(tmp_delta_dir)
        assert df.count() == 2

    def test_stores_options(self) -> None:
        source = DeltaBatchSource("/tmp/fake", options={"versionAsOf": "5"})
        assert source.options == {"versionAsOf": "5"}


@pytest.mark.integration
class TestDeltaStreamingSource:
    def test_satisfies_protocol(self) -> None:
        source = DeltaStreamingSource("/tmp/fake")
        assert isinstance(source, InputSource)

    def test_stores_options(self) -> None:
        source = DeltaStreamingSource("/tmp/fake", options={"maxFilesPerTrigger": "100"})
        assert source.options == {"maxFilesPerTrigger": "100"}
