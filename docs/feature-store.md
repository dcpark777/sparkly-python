# Feature Store

## Overview

The feature store computes transaction-based features for fraud detection and risk scoring. It reads raw transaction events from Delta, computes aggregated features per user, and writes the results to Delta tables for downstream model consumption.

Two feature sets are computed:

| Feature Set | Schema | Jobs | Description |
|-------------|--------|------|-------------|
| **User Features** | `UserFeatures` | `FeatureStreamingJob` | Short-term (1h) and medium-term (24h) transaction aggregations |
| **Velocity Features** | `VelocityFeatures` | `VelocityBatchJob`, `VelocityStreamingJob` | Rate-of-change patterns — time gaps, amount deltas, frequency acceleration, email frequency |

## Schemas

### UserFeatures

Aggregated transaction features per user, computed from 1-hour and 24-hour windows.

| Field | Type | Description |
|-------|------|-------------|
| `user_id` | `str` | User identifier |
| `tx_count_1h` | `int` | Transaction count in last 1 hour |
| `tx_amount_sum_1h` | `float` | Total transaction amount in last 1 hour |
| `tx_amount_avg_24h` | `float` | Average transaction amount in last 24 hours |
| `unique_merchants_24h` | `int` | Distinct merchants in last 24 hours |
| `max_amount_24h` | `float` | Largest transaction in last 24 hours |
| `computed_at` | `datetime` | Computation timestamp |

### VelocityFeatures

Rate-of-change patterns in user behavior. Captures how quickly a user's transaction patterns are changing — useful for detecting account takeover or unusual spending.

| Field | Type | Description |
|-------|------|-------------|
| `user_id` | `str` | User identifier |
| `avg_time_between_tx` | `float` | Average seconds between consecutive transactions |
| `min_time_between_tx` | `float` | Minimum seconds between consecutive transactions |
| `amount_delta` | `float` | Difference between last two transaction amounts |
| `avg_amount_delta` | `float` | Average absolute change between consecutive amounts |
| `tx_frequency_acceleration` | `float` | Rate of change in transaction frequency |
| `email_tx_count_1d` | `int` | Transactions from the same email in last 1 day |
| `email_tx_count_2d` | `int` | Same, 2-day window |
| `email_tx_count_3d` | `int` | Same, 3-day window |
| `email_tx_count_5d` | `int` | Same, 5-day window |
| `email_tx_count_7d` | `int` | Same, 7-day window |
| `computed_at` | `datetime` | Computation timestamp |

## Jobs

### FeatureStreamingJob

Computes `UserFeatures` from streaming transaction events.

- **Input**: Raw transaction events (Delta, streaming)
- **Output**: `UserFeatures` (Delta, append)
- **Trigger**: Every 30 seconds
- **Logic**: Joins 1-hour windowed aggregations with 24-hour windowed aggregations on `user_id`

```bash
python -m src.feature_store.streaming.feature_streaming_job --config conf/dev/feature_store_streaming.yaml
```

### VelocityBatchJob / VelocityStreamingJob

Computes `VelocityFeatures` from transaction history (batch) or transaction events (streaming).

- **Input**: Transaction data (Delta)
- **Output**: `VelocityFeatures` (Delta)
- **Optional**: Email frequency features via a static lookup table join

```bash
# Batch
python -m src.feature_store.batch.velocity_batch_job --config conf/dev/velocity_batch.yaml

# Streaming
python -m src.feature_store.streaming.velocity_streaming_job --config conf/dev/velocity_streaming.yaml
```

## Configuration

### Basic (FeatureStreamingJob)

```yaml
job_name: feature_store_streaming
env: dev
source_path: /mnt/raw/transactions
target_path: /mnt/features/user_features
checkpoint_path: /mnt/checkpoints/feature_store_streaming
```

### With Email Lookup (VelocityBatchJob / VelocityStreamingJob)

```yaml
job_name: velocity_features_batch
env: dev
source_path: /mnt/raw/transactions
target_path: /mnt/features/velocity_features
extra:
  email_lookup_path: /mnt/lookups/user_email   # optional — static dimension table
  email_join_key: user_id                       # join key (default: user_id)
```

When `email_lookup_path` is set, the job joins the transaction data with the email lookup table and computes email frequency counts across 1d/2d/3d/5d/7d windows. When omitted, email frequency columns are filled with zeros.

## Transformations

All feature computation logic lives in `src/feature_store/transformations.py` as pure functions (`DataFrame -> DataFrame`). This makes them independently testable.

### Streaming (windowed aggregation)

| Function | Description |
|----------|-------------|
| `compute_hourly_features(df)` | 1-hour sliding window: tx count, amount sum |
| `compute_daily_features(df)` | 24-hour sliding window: avg amount, unique merchants, max amount |
| `compute_velocity_features(df)` | Windowed velocity: time gaps, amount deltas, frequency acceleration |
| `compute_email_frequency(df)` | Windowed email frequency across 1d-7d lookback windows |

### Batch (full-history)

| Function | Description |
|----------|-------------|
| `compute_batch_hourly_features(df)` | Same as streaming but over full history with explicit windows |
| `compute_batch_daily_features(df)` | Same as streaming but over full history |
| `compute_batch_velocity_features(df)` | Uses Window lag for row-by-row velocity computation |
| `compute_batch_email_frequency(df)` | Full-history email frequency with rangeBetween windows |

## Adding a New Feature

1. Add the field to the schema in `src/feature_store/schemas.py`:
   ```python
   @dataclass
   class UserFeatures(SparkSchema):
       # ... existing fields ...
       new_feature: float
   ```

2. Add the computation in `src/feature_store/transformations.py`:
   ```python
   def compute_new_feature(df: DataFrame) -> DataFrame:
       return df.groupBy("user_id", F.window("timestamp", "1 hour")).agg(
           F.some_agg("column").alias("new_feature")
       )
   ```

3. Wire it into the job's `compute()` method, joining with existing features.

4. Add tests in `tests/feature_store/test_transformations.py`.
