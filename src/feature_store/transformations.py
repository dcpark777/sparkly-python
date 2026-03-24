"""Feature computation transformations.

Pure functions: DataFrame in, DataFrame out. Independently testable
and composable in both batch and streaming contexts.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def compute_hourly_features(df: DataFrame) -> DataFrame:
    """Compute 1-hour rolling features per user.

    Args:
        df: Transaction DataFrame with columns: user_id, amount, timestamp.

    Returns:
        DataFrame with columns: user_id, window, tx_count_1h, tx_amount_sum_1h.
    """
    return (
        df.withWatermark("timestamp", "10 minutes")
        .groupBy(
            F.col("user_id"),
            F.window("timestamp", "1 hour", "10 minutes"),
        )
        .agg(
            F.count("*").alias("tx_count_1h"),
            F.sum("amount").alias("tx_amount_sum_1h"),
        )
    )


def compute_daily_features(df: DataFrame) -> DataFrame:
    """Compute 24-hour rolling features per user.

    Args:
        df: Transaction DataFrame with columns: user_id, amount, merchant, timestamp.

    Returns:
        DataFrame with columns: user_id, window, tx_amount_avg_24h,
        unique_merchants_24h, max_amount_24h.
    """
    return (
        df.withWatermark("timestamp", "10 minutes")
        .groupBy(
            F.col("user_id"),
            F.window("timestamp", "24 hours", "1 hour"),
        )
        .agg(
            F.avg("amount").alias("tx_amount_avg_24h"),
            F.countDistinct("merchant").alias("unique_merchants_24h"),
            F.max("amount").alias("max_amount_24h"),
        )
    )


def compute_batch_hourly_features(df: DataFrame) -> DataFrame:
    """Compute 1-hour rolling features per user (batch mode — no watermark).

    Args:
        df: Transaction DataFrame with columns: user_id, amount, timestamp.

    Returns:
        DataFrame with columns: user_id, tx_count_1h, tx_amount_sum_1h.
    """
    one_hour = Window.partitionBy("user_id").orderBy(F.col("timestamp").cast("long")).rangeBetween(-3600, 0)
    return (
        df.withColumn("tx_count_1h", F.count("*").over(one_hour))
        .withColumn("tx_amount_sum_1h", F.sum("amount").over(one_hour))
        .select("user_id", "timestamp", "tx_count_1h", "tx_amount_sum_1h")
    )


def compute_batch_daily_features(df: DataFrame) -> DataFrame:
    """Compute 24-hour rolling features per user (batch mode — no watermark).

    Args:
        df: Transaction DataFrame with columns: user_id, amount, merchant, timestamp.

    Returns:
        DataFrame with columns: user_id, tx_amount_avg_24h,
        unique_merchants_24h, max_amount_24h.
    """
    one_day = Window.partitionBy("user_id").orderBy(F.col("timestamp").cast("long")).rangeBetween(-86400, 0)
    return (
        df.withColumn("tx_amount_avg_24h", F.avg("amount").over(one_day))
        .withColumn("max_amount_24h", F.max("amount").over(one_day))
        .groupBy("user_id")
        .agg(
            F.last("tx_amount_avg_24h").alias("tx_amount_avg_24h"),
            F.countDistinct("merchant").alias("unique_merchants_24h"),
            F.last("max_amount_24h").alias("max_amount_24h"),
        )
    )
