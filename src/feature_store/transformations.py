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


# ── Velocity features (streaming) ────────────────────────


def compute_velocity_features(df: DataFrame) -> DataFrame:
    """Compute transaction velocity features per user (streaming).

    Uses windowed aggregation with collect_list + array functions
    to compute inter-transaction gaps and amount deltas without UDFs.

    Args:
        df: Transaction DataFrame with columns: user_id, amount, timestamp.

    Returns:
        DataFrame with columns: user_id, window, avg_time_between_tx,
        min_time_between_tx, amount_delta, avg_amount_delta,
        tx_frequency_acceleration, computed_at.
    """
    windowed = (
        df.withWatermark("timestamp", "10 minutes")
        .groupBy(
            F.col("user_id"),
            F.window("timestamp", "1 hour", "10 minutes"),
        )
        .agg(
            F.sort_array(F.collect_list(F.struct("timestamp", "amount"))).alias("events"),
            F.count("*").alias("total_count"),
        )
    )

    # Extract sorted timestamps and amounts as arrays
    with_arrays = windowed.withColumn(
        "timestamps", F.transform("events", lambda e: e["timestamp"].cast("double"))
    ).withColumn("amounts", F.transform("events", lambda e: e["amount"]))

    # Compute inter-transaction time gaps (seconds)
    with_gaps = with_arrays.withColumn(
        "time_gaps",
        F.expr(
            "transform(sequence(1, size(timestamps) - 1), i -> timestamps[i] - timestamps[i - 1])"
        ),
    )

    # Compute amount deltas
    with_deltas = with_gaps.withColumn(
        "amount_deltas",
        F.expr("transform(sequence(1, size(amounts) - 1), i -> amounts[i] - amounts[i - 1])"),
    )

    # Frequency acceleration: count in second half vs first half of window
    midpoint = with_deltas.withColumn("mid", F.expr("cast(size(events) / 2 as int)"))
    with_accel = midpoint.withColumn("first_half_count", F.col("mid")).withColumn(
        "second_half_count", F.col("total_count") - F.col("mid")
    )

    return with_accel.select(
        "user_id",
        "window",
        F.coalesce(
            F.expr("aggregate(time_gaps, cast(0.0 as double), (acc, x) -> acc + x) / size(time_gaps)"),
            F.lit(0.0),
        ).alias("avg_time_between_tx"),
        F.coalesce(F.array_min("time_gaps"), F.lit(0.0)).alias("min_time_between_tx"),
        F.coalesce(F.element_at("amount_deltas", F.size("amount_deltas")), F.lit(0.0)).alias("amount_delta"),
        F.coalesce(
            F.expr("aggregate(amount_deltas, cast(0.0 as double), (acc, x) -> acc + x) / size(amount_deltas)"),
            F.lit(0.0),
        ).alias("avg_amount_delta"),
        F.when(F.col("first_half_count") > 0, F.col("second_half_count") / F.col("first_half_count"))
        .otherwise(F.lit(1.0))
        .alias("tx_frequency_acceleration"),
        F.current_timestamp().alias("computed_at"),
    )


# ── Velocity features (batch) ────────────────────────────


def compute_batch_velocity_features(df: DataFrame) -> DataFrame:
    """Compute transaction velocity features per user (batch mode).

    Uses Window lag() for clean row-by-row velocity computation,
    then aggregates per user over a 1-hour rolling window.

    Args:
        df: Transaction DataFrame with columns: user_id, amount, timestamp.

    Returns:
        DataFrame with columns: user_id, avg_time_between_tx,
        min_time_between_tx, amount_delta, avg_amount_delta,
        tx_frequency_acceleration, computed_at.
    """
    user_order = Window.partitionBy("user_id").orderBy("timestamp")

    # Lag-based deltas
    with_lags = (
        df.withColumn("prev_timestamp", F.lag("timestamp", 1).over(user_order))
        .withColumn("prev_amount", F.lag("amount", 1).over(user_order))
        .withColumn(
            "time_gap",
            F.col("timestamp").cast("double") - F.col("prev_timestamp").cast("double"),
        )
        .withColumn("amount_delta", F.col("amount") - F.col("prev_amount"))
    )

    # 1-hour rolling window for aggregation
    one_hour = Window.partitionBy("user_id").orderBy(F.col("timestamp").cast("long")).rangeBetween(-3600, 0)

    with_rolling = (
        with_lags.withColumn("avg_time_between_tx", F.avg("time_gap").over(one_hour))
        .withColumn("min_time_between_tx", F.min("time_gap").over(one_hour))
        .withColumn("avg_amount_delta", F.avg("amount_delta").over(one_hour))
    )

    # Frequency acceleration: recent 30min vs earlier 30min
    recent_30m = Window.partitionBy("user_id").orderBy(F.col("timestamp").cast("long")).rangeBetween(-1800, 0)
    earlier_30m = Window.partitionBy("user_id").orderBy(F.col("timestamp").cast("long")).rangeBetween(-3600, -1800)

    with_accel = with_rolling.withColumn("recent_count", F.count("*").over(recent_30m)).withColumn(
        "earlier_count", F.count("*").over(earlier_30m)
    )

    # Take the latest row per user as the final velocity snapshot
    return (
        with_accel.withColumn(
            "tx_frequency_acceleration",
            F.when(F.col("earlier_count") > 0, F.col("recent_count") / F.col("earlier_count")).otherwise(F.lit(1.0)),
        )
        .withColumn("row_num", F.row_number().over(user_order.rowsBetween(Window.unboundedPreceding, 0)))
        .withColumn("max_row", F.count("*").over(Window.partitionBy("user_id")))
        .filter(F.col("row_num") == F.col("max_row"))
        .select(
            "user_id",
            F.coalesce("avg_time_between_tx", F.lit(0.0)).alias("avg_time_between_tx"),
            F.coalesce("min_time_between_tx", F.lit(0.0)).alias("min_time_between_tx"),
            F.coalesce("amount_delta", F.lit(0.0)).alias("amount_delta"),
            F.coalesce("avg_amount_delta", F.lit(0.0)).alias("avg_amount_delta"),
            "tx_frequency_acceleration",
            F.current_timestamp().alias("computed_at"),
        )
    )


# ── Email frequency features (streaming) ─────────────────


_EMAIL_LOOKBACK_DAYS = {
    "email_tx_count_1d": 1,
    "email_tx_count_2d": 2,
    "email_tx_count_3d": 3,
    "email_tx_count_5d": 5,
    "email_tx_count_7d": 7,
}


def compute_email_frequency(df: DataFrame) -> DataFrame:
    """Compute email transaction frequency per user (streaming).

    Counts how many transactions the user's email has been associated
    with in the past 1, 2, 3, 5, and 7 days using windowed aggregation.

    Args:
        df: DataFrame with columns: user_id, email, timestamp.

    Returns:
        DataFrame with columns: user_id, window, email_tx_count_1d
        through email_tx_count_7d.
    """
    # Use the largest lookback (7 days) as the streaming window
    windowed = (
        df.withWatermark("timestamp", "10 minutes")
        .groupBy(
            F.col("user_id"),
            F.col("email"),
            F.window("timestamp", "7 days", "1 hour"),
        )
        .agg(
            F.collect_list(F.struct("timestamp")).alias("events"),
        )
    )

    # For each lookback, count events within that sub-window
    result = windowed
    for col_name, days in _EMAIL_LOOKBACK_DAYS.items():
        cutoff_seconds = days * 86400
        result = result.withColumn(
            col_name,
            F.expr(
                f"size(filter(events, e -> "
                f"cast(e.timestamp as double) >= cast(window.end as double) - {cutoff_seconds}))"
            ).cast("long"),
        )

    return result.select(
        "user_id",
        "window",
        *_EMAIL_LOOKBACK_DAYS.keys(),
    )


# ── Email frequency features (batch) ─────────────────────


def compute_batch_email_frequency(df: DataFrame) -> DataFrame:
    """Compute email transaction frequency per user (batch mode).

    Counts how many transactions the user's email has been associated
    with in the past 1, 2, 3, 5, and 7 days using range-based windows.

    Args:
        df: DataFrame with columns: user_id, email, timestamp.

    Returns:
        DataFrame with columns: user_id, email_tx_count_1d through
        email_tx_count_7d.
    """
    user_order = Window.partitionBy("user_id").orderBy("timestamp")

    # Count transactions per email over each lookback window
    result = df
    for col_name, days in _EMAIL_LOOKBACK_DAYS.items():
        seconds = days * 86400
        email_window = (
            Window.partitionBy("email")
            .orderBy(F.col("timestamp").cast("long"))
            .rangeBetween(-seconds, 0)
        )
        result = result.withColumn(col_name, F.count("*").over(email_window))

    # Take the latest row per user
    return (
        result.withColumn(
            "row_num",
            F.row_number().over(user_order.rowsBetween(Window.unboundedPreceding, 0)),
        )
        .withColumn("max_row", F.count("*").over(Window.partitionBy("user_id")))
        .filter(F.col("row_num") == F.col("max_row"))
        .select("user_id", *_EMAIL_LOOKBACK_DAYS.keys())
    )
