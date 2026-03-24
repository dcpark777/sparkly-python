"""Tests for common transformations."""

import pytest
from chispa.dataframe_comparer import assert_df_equality
from pyspark.sql import SparkSession
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from src.core.transformations.example_transforms import deduplicate_by_key, filter_nulls


@pytest.mark.integration
class TestDeduplicateByKey:
    def test_keeps_latest_row(self, spark: SparkSession) -> None:
        schema = StructType(
            [
                StructField("id", StringType()),
                StructField("value", StringType()),
                StructField("version", IntegerType()),
            ]
        )
        data = [("a", "old", 1), ("a", "new", 2), ("b", "only", 1)]
        df = spark.createDataFrame(data, schema)

        result = deduplicate_by_key(df, key_columns=["id"], order_column="version")
        expected = spark.createDataFrame([("a", "new", 2), ("b", "only", 1)], schema)

        assert_df_equality(result, expected, ignore_row_order=True)


@pytest.mark.integration
class TestFilterNulls:
    def test_removes_rows_with_nulls(self, spark: SparkSession) -> None:
        schema = StructType(
            [
                StructField("id", StringType()),
                StructField("name", StringType()),
            ]
        )
        data = [("1", "alice"), ("2", None), (None, "bob")]
        df = spark.createDataFrame(data, schema)

        result = filter_nulls(df, ["id", "name"])
        expected = spark.createDataFrame([("1", "alice")], schema)

        assert_df_equality(result, expected)
