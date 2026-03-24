"""Tests for InputSource protocol."""

from pyspark.sql import DataFrame, SparkSession

from src.core.io import InputSource


class _CustomSource:
    """A source that satisfies InputSource via structural subtyping."""

    def __init__(self, data: list[tuple], columns: list[str]) -> None:
        self.data = data
        self.columns = columns

    def read(self, spark: SparkSession) -> DataFrame:
        return spark.createDataFrame(self.data, self.columns)


class _BadSource:
    """Does not satisfy InputSource — wrong method name."""

    def load(self, spark: SparkSession) -> DataFrame: ...


class TestInputSourceProtocol:
    def test_custom_source_satisfies_protocol(self) -> None:
        source = _CustomSource([("a",)], ["col"])
        assert isinstance(source, InputSource)

    def test_bad_source_does_not_satisfy_protocol(self) -> None:
        source = _BadSource()
        assert not isinstance(source, InputSource)

    def test_custom_source_reads_data(self, spark: SparkSession) -> None:
        source = _CustomSource([("a", 1), ("b", 2)], ["id", "value"])
        df = source.read(spark)
        assert df.count() == 2
        assert df.columns == ["id", "value"]
