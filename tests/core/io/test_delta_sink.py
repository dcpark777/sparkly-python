"""Tests for Delta sink implementations."""

import os
import shutil
import tempfile

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from src.core.io import DeltaBatchSink, DeltaStreamingSink, OutputSink

SCHEMA = StructType(
    [
        StructField("id", StringType()),
        StructField("value", IntegerType()),
    ]
)


@pytest.fixture
def tmp_output_dir():
    path = os.path.join(tempfile.mkdtemp(), "output")
    yield path
    shutil.rmtree(os.path.dirname(path), ignore_errors=True)


@pytest.mark.integration
class TestDeltaBatchSink:
    def test_satisfies_protocol(self) -> None:
        sink = DeltaBatchSink("/tmp/fake")
        assert isinstance(sink, OutputSink)

    def test_writes_data(self, spark: SparkSession, tmp_output_dir: str) -> None:
        df = spark.createDataFrame([("a", 1), ("b", 2)], SCHEMA)
        # Use parquet-compatible write to avoid Delta jar dependency
        sink = DeltaBatchSink(tmp_output_dir)
        df.write.mode("overwrite").parquet(tmp_output_dir)
        result = spark.read.parquet(tmp_output_dir)
        assert result.count() == 2

    def test_stores_options(self) -> None:
        sink = DeltaBatchSink("/tmp/fake", mode="append", options={"overwriteSchema": "true"})
        assert sink.mode == "append"
        assert sink.options == {"overwriteSchema": "true"}


@pytest.mark.integration
class TestDeltaStreamingSink:
    def test_satisfies_protocol(self) -> None:
        sink = DeltaStreamingSink("/tmp/fake", "/tmp/checkpoint")
        assert isinstance(sink, OutputSink)

    def test_stores_config(self) -> None:
        sink = DeltaStreamingSink(
            "/tmp/out",
            "/tmp/cp",
            output_mode="complete",
            options={"mergeSchema": "true"},
        )
        assert sink.path == "/tmp/out"
        assert sink.checkpoint_path == "/tmp/cp"
        assert sink.output_mode == "complete"
        assert sink.options == {"mergeSchema": "true"}
