"""Example reusable transformations.

Each transformation is a pure function: DataFrame in, DataFrame out.
This makes them independently testable and composable.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def add_processing_timestamp(df: DataFrame) -> DataFrame:
    """Add a column with the current processing timestamp."""
    return df.withColumn("processed_at", F.current_timestamp())


def deduplicate_by_key(df: DataFrame, key_columns: list[str], order_column: str) -> DataFrame:
    """Keep the latest row per key based on an ordering column."""
    from pyspark.sql.window import Window

    window = Window.partitionBy(*key_columns).orderBy(F.col(order_column).desc())
    return df.withColumn("_row_num", F.row_number().over(window)).filter(F.col("_row_num") == 1).drop("_row_num")


def filter_nulls(df: DataFrame, columns: list[str]) -> DataFrame:
    """Drop rows where any of the specified columns are null."""
    condition = F.lit(True)
    for col in columns:
        condition = condition & F.col(col).isNotNull()
    return df.filter(condition)
