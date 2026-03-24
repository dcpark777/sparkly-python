"""Built-in Delta Lake input sources."""

from pyspark.sql import DataFrame, SparkSession


class DeltaBatchSource:
    """Reads a batch DataFrame from a Delta table.

    Usage::

        source = DeltaBatchSource("/mnt/raw/events")
        df = source.read(spark)

        # With options:
        source = DeltaBatchSource("/mnt/raw/events", options={"versionAsOf": "5"})
    """

    def __init__(self, path: str, options: dict | None = None) -> None:
        self.path = path
        self.options = options or {}

    def read(self, spark: SparkSession) -> DataFrame:
        reader = spark.read.format("delta")
        for key, value in self.options.items():
            reader = reader.option(key, value)
        return reader.load(self.path)


class DeltaStreamingSource:
    """Reads a streaming DataFrame from a Delta table.

    Usage::

        source = DeltaStreamingSource("/mnt/raw/events")
        df = source.read(spark)  # returns a streaming DataFrame

        # With options:
        source = DeltaStreamingSource("/mnt/raw/events", options={"maxFilesPerTrigger": "100"})
    """

    def __init__(self, path: str, options: dict | None = None) -> None:
        self.path = path
        self.options = options or {}

    def read(self, spark: SparkSession) -> DataFrame:
        reader = spark.readStream.format("delta")
        for key, value in self.options.items():
            reader = reader.option(key, value)
        return reader.load(self.path)
