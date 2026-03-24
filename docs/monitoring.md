# ML Model Monitoring

## Overview

The monitoring app watches ML model inference logs for quality, performance, and data issues. It computes configurable metrics over sliding time windows and writes results to a single Delta table.

Two job types are provided:

- **Batch** (`MonitoringBatchJob`) — reads a Delta table of historical inference logs and computes metrics. Run on a schedule (e.g., hourly via Databricks).
- **Streaming** (`MonitoringStreamingJob`) — reads a Delta table as a structured stream and continuously computes metrics with watermark-based windowing.

Both jobs use the same metric plugins and transformation logic. The only difference is watermark handling and lifecycle management.

## Input Data Requirements

The monitoring app expects inference logs matching the `InferenceLog` schema:

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `request_id` | `string` | Yes | Unique identifier for the inference request |
| `model_name` | `string` | Yes | Name of the ML model |
| `model_version` | `string` | Yes | Version of the ML model |
| `timestamp` | `timestamp` | Yes | When the inference occurred |
| `prediction` | `double` | No | Model prediction value (null if inference failed) |
| `latency_ms` | `double` | No | Inference latency in milliseconds |
| `error_code` | `string` | No | Error code if inference failed (null on success) |
| `features` | `map<string, double>` | No | Input feature name-value pairs sent to the model |

### Which Fields Each Metric Needs

| Metric | Required Fields | Optional Fields |
|--------|----------------|-----------------|
| `latency_throughput` | `model_name`, `model_version`, `timestamp`, `latency_ms` | — |
| `error_rate` | `model_name`, `model_version`, `timestamp`, `error_code`, `prediction` | — |
| `prediction_distribution` | `model_name`, `model_version`, `timestamp`, `prediction` | — |
| `data_drift` | `model_name`, `model_version`, `timestamp`, `features` | — |

## Supported Metrics

All metrics are pluggable — enable or disable any combination via YAML config.

### latency_throughput

Monitors inference latency and request volume per window.

**metric_value:** Highest configured percentile (e.g., p99).

**details JSON:**
```json
{
  "request_count": 1500,
  "avg_latency": 25.3,
  "p50": 18.0,
  "p95": 45.0,
  "p99": 120.0
}
```

**Parameters:**

| Param | Type | Default | Description |
|-------|------|---------|-------------|
| `latency_column` | `string` | `"latency_ms"` | Column containing latency values |
| `percentiles` | `list[float]` | `[0.5, 0.95, 0.99]` | Percentiles to compute |

### error_rate

Tracks error frequency and null prediction rates per window.

**metric_value:** Error rate (error_count / total_count).

**details JSON:**
```json
{
  "total_count": 1000,
  "error_count": 15,
  "null_prediction_count": 20,
  "error_rate": 0.015
}
```

**Parameters:**

| Param | Type | Default | Description |
|-------|------|---------|-------------|
| `error_column` | `string` | `"error_code"` | Column containing error codes (null = no error) |
| `null_prediction_column` | `string` | `"prediction"` | Column to check for null predictions |

### prediction_distribution

Tracks prediction value statistics for distribution monitoring and anomaly detection.

**metric_value:** Mean prediction value.

**details JSON:**
```json
{
  "prediction_count": 980,
  "mean_prediction": 0.42,
  "stddev_prediction": 0.28,
  "min_prediction": 0.01,
  "max_prediction": 0.99
}
```

**Parameters:**

| Param | Type | Default | Description |
|-------|------|---------|-------------|
| `prediction_column` | `string` | `"prediction"` | Column containing prediction values |

### data_drift

Computes per-feature statistics to detect distribution drift. Produces one row per feature per window.

**metric_value:** Feature standard deviation (0.0 if only one sample).

**dimensions:** `{"feature": "<feature_name>"}` — identifies which feature this row tracks.

**details JSON:**
```json
{
  "mean": 125.5,
  "stddev": 45.2,
  "sample_count": 500,
  "min_val": 0.5,
  "max_val": 10000.0
}
```

**Parameters:**

| Param | Type | Default | Description |
|-------|------|---------|-------------|
| `features` | `list[string]` | all features | Subset of feature names to monitor (omit to monitor all) |
| `threshold` | `float` | — | Drift threshold (reserved for future alerting) |

## Output Schema

All metrics write to a single table using the `MonitoringResult` schema:

| Field | Type | Description |
|-------|------|-------------|
| `model_name` | `string` | Model being monitored |
| `model_version` | `string` | Model version |
| `metric_name` | `string` | Metric identifier (e.g., `"latency_throughput"`, `"error_rate"`) |
| `window_start` | `timestamp` | Start of the aggregation window |
| `window_end` | `timestamp` | End of the aggregation window |
| `metric_value` | `double` | Primary scalar value (meaning varies by metric — see above) |
| `dimensions` | `map<string, string>` | Metric-specific dimensions (e.g., feature name for data_drift) |
| `details` | `string` | JSON blob with full metric details (see per-metric sections above) |
| `computed_at` | `timestamp` | When this result was computed |

### Querying Results

```sql
-- Latest error rate per model
SELECT model_name, model_version, metric_value AS error_rate, window_end
FROM monitoring_results
WHERE metric_name = 'error_rate'
ORDER BY window_end DESC;

-- P99 latency trend
SELECT window_end, get_json_object(details, '$.p99') AS p99_latency
FROM monitoring_results
WHERE metric_name = 'latency_throughput'
  AND model_name = 'fraud_detector'
ORDER BY window_end;

-- Per-feature drift
SELECT dimensions['feature'] AS feature_name,
       metric_value AS stddev,
       get_json_object(details, '$.mean') AS mean
FROM monitoring_results
WHERE metric_name = 'data_drift'
  AND model_name = 'fraud_detector';
```

## Configuration

Monitoring config lives in the `extra` section of the standard `JobConfig` YAML:

```yaml
job_name: ml_monitoring_batch
env: dev
source_path: /mnt/inference_logs/my_model       # Delta table with InferenceLog data
target_path: /mnt/monitoring/my_model/metrics    # Delta table for MonitoringResult output

extra:
  model_name: fraud_detector
  model_version: "v2.1"

  # Optional: baseline stats for drift detection
  baseline_path: /mnt/baselines/fraud_detector_v2.1

  # Window configuration
  window:
    duration: "1 hour"       # Aggregation window size (default: "1 hour")
    slide: "15 minutes"      # Slide interval (default: "15 minutes")
    watermark: "10 minutes"  # Late data tolerance, streaming only (default: "10 minutes")

  # Enable/disable metrics and set parameters
  metrics:
    - name: latency_throughput
      enabled: true
      params:
        latency_column: latency_ms
        percentiles: [0.5, 0.95, 0.99]

    - name: error_rate
      enabled: true
      params:
        error_column: error_code
        null_prediction_column: prediction

    - name: prediction_distribution
      enabled: true
      params:
        prediction_column: prediction

    - name: data_drift
      enabled: true
      params:
        features: [amount, merchant_count, avg_latency]
        threshold: 0.05
```

For streaming jobs, add a `checkpoint_path`:
```yaml
checkpoint_path: /mnt/checkpoints/ml_monitoring_streaming
```

## Running

### Local

```bash
# Batch
python -m src.monitoring.batch.monitoring_batch_job --config conf/dev/monitoring_batch.yaml

# Streaming
python -m src.monitoring.streaming.monitoring_streaming_job --config conf/dev/monitoring_streaming.yaml
```

Or via installed entry points:

```bash
sparkly-monitoring-batch --config conf/dev/monitoring_batch.yaml
sparkly-monitoring-stream --config conf/dev/monitoring_streaming.yaml
```

### Databricks

Jobs are deployed using `python_wheel_task`, which installs the project wheel and invokes the same `project.scripts` entry points used locally. This gives a single execution path across all environments.

Deployment configs are in `deployment/databricks/`:
- `monitoring_batch_job.json` — scheduled hourly
- `monitoring_streaming_job.json` — continuous

The key section in each config:

```json
{
  "python_wheel_task": {
    "package_name": "sparkly_python",
    "entry_point": "sparkly-monitoring-batch",
    "parameters": ["--config", "conf/prod/monitoring_batch.yaml"]
  },
  "libraries": [
    {"whl": "s3://your-datalake/wheels/sparkly_python-0.1.0-py3-none-any.whl"},
    {"pypi": {"package": "pydantic>=2.0"}},
    {"pypi": {"package": "pyyaml>=6.0"}}
  ]
}
```

The workflow is:

1. `make publish` — builds the wheel and uploads to S3
2. Databricks installs the wheel + dependencies on the cluster
3. Databricks calls the named entry point (e.g., `sparkly-monitoring-batch`)
4. The entry point's `main()` parses `--config`, loads config, and runs the job

## Adding a New Metric

The metric system uses a registry pattern. To add a new metric:

1. **Create the metric file** at `src/monitoring/metrics/my_metric.py`:

```python
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.monitoring.metrics.base import MetricPlugin
from src.monitoring.metrics.registry import register_metric


@register_metric
class MyMetric(MetricPlugin):
    def name(self) -> str:
        return "my_metric"

    def compute(self, df, window_duration, slide_duration, watermark, params):
        # Streaming version (with watermark)
        return (
            df.withWatermark("timestamp", watermark)
            .groupBy(
                F.col("model_name"),
                F.col("model_version"),
                F.window("timestamp", window_duration, slide_duration),
            )
            .agg(...)  # your aggregations
            .select(
                "model_name", "model_version",
                F.lit("my_metric").alias("metric_name"),
                F.col("window.start").alias("window_start"),
                F.col("window.end").alias("window_end"),
                F.col("...").alias("metric_value"),
                F.lit(None).cast("map<string,string>").alias("dimensions"),
                F.to_json(F.struct(...)).alias("details"),
                F.current_timestamp().alias("computed_at"),
            )
        )

    def compute_batch(self, df, window_duration, slide_duration, params):
        # Same logic without watermark
        ...
```

2. **Register it** by adding an import to `src/monitoring/metrics/__init__.py`:

```python
from src.monitoring.metrics import my_metric  # noqa: F401
```

3. **Enable it** in your YAML config:

```yaml
metrics:
  - name: my_metric
    enabled: true
    params:
      custom_param: value
```

4. **Add tests** at `tests/monitoring/metrics/test_my_metric.py`.

The output DataFrame **must** have exactly these columns: `model_name`, `model_version`, `metric_name`, `window_start`, `window_end`, `metric_value`, `dimensions`, `details`, `computed_at`.
