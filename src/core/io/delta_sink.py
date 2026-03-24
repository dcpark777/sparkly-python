"""Built-in Delta Lake output sinks."""

from pyspark.sql import DataFrame
from pyspark.sql.streaming import StreamingQuery


class DeltaBatchSink:
    """Writes a batch DataFrame to a Delta table.

    Usage::

        sink = DeltaBatchSink("/mnt/curated/events")
        sink.write(df)

        # With custom mode and options:
        sink = DeltaBatchSink("/mnt/curated/events", mode="append", options={"overwriteSchema": "true"})
    """

    def __init__(self, path: str, mode: str = "overwrite", options: dict | None = None) -> None:
        self.path = path
        self.mode = mode
        self.options = options or {}

    def write(self, df: DataFrame, trigger: dict | None = None) -> None:
        writer = df.write.format("delta").mode(self.mode)
        for key, value in self.options.items():
            writer = writer.option(key, value)
        writer.save(self.path)


class DeltaStreamingSink:
    """Writes a streaming DataFrame to a Delta table.

    Usage::

        sink = DeltaStreamingSink("/mnt/curated/events", "/mnt/checkpoints/events")
        query = sink.write(df, trigger={"processingTime": "30 seconds"})

        # With custom output mode and options:
        sink = DeltaStreamingSink(
            "/mnt/curated/events",
            "/mnt/checkpoints/events",
            output_mode="complete",
            options={"mergeSchema": "true"},
        )
    """

    def __init__(
        self,
        path: str,
        checkpoint_path: str,
        output_mode: str = "append",
        options: dict | None = None,
    ) -> None:
        self.path = path
        self.checkpoint_path = checkpoint_path
        self.output_mode = output_mode
        self.options = options or {}

    def write(self, df: DataFrame, trigger: dict | None = None) -> StreamingQuery:
        writer = (
            df.writeStream.format("delta")
            .outputMode(self.output_mode)
            .option("checkpointLocation", self.checkpoint_path)
        )
        for key, value in self.options.items():
            writer = writer.option(key, value)

        trigger = trigger or {}
        if "processingTime" in trigger:
            writer = writer.trigger(processingTime=trigger["processingTime"])
        elif "availableNow" in trigger:
            writer = writer.trigger(availableNow=True)
        elif "once" in trigger:
            writer = writer.trigger(once=True)

        return writer.start(self.path)
