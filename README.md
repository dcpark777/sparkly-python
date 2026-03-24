# sparkly-python

PySpark framework for building batch and streaming data pipelines on Databricks. Provides base classes, pluggable I/O, schema management, and utilities that applications build on.

## Quick Start

```bash
# Install dependencies
make install

# Run tests
make test

# Run an example batch job locally
python -m src.examples.batch.example_batch_job_v2 --config conf/dev/example_batch.yaml
```

## Building a New Job

### Batch Job

```python
from src.core.base import SparkBatchJob
from src.core.io import DeltaBatchSource, DeltaBatchSink

class MyBatchJob(SparkBatchJob):
    def compute(self, df):
        return df.filter(df["status"] == "active")

# Wire up I/O and run:
MyBatchJob(
    config,
    input_source=DeltaBatchSource("/mnt/raw/events"),
    output_sink=DeltaBatchSink("/mnt/curated/events"),
).run()
```

### Streaming Job

```python
from src.core.base import SparkStreamingJob
from src.core.io import DeltaStreamingSource, DeltaStreamingSink

class MyStreamingJob(SparkStreamingJob):
    def compute(self, df):
        return df.filter(df["status"] == "active")

    def get_trigger(self):
        return {"processingTime": "30 seconds"}

MyStreamingJob(
    config,
    input_source=DeltaStreamingSource("/mnt/raw/events"),
    output_sink=DeltaStreamingSink("/mnt/curated/events", "/mnt/checkpoints/my_job"),
).run()
```

You can also override `read_input()` and `write_output()` directly instead of using sources/sinks — see the [architecture guide](docs/architecture.md#adding-a-new-application) for both patterns.

## Building a Custom Source or Sink

Sources and sinks use Python's `Protocol` — implement the right method signature and it works. No inheritance required.

```python
# Custom source — any class with a read(spark) -> DataFrame method
class ParquetSource:
    def __init__(self, path: str):
        self.path = path

    def read(self, spark):
        return spark.read.parquet(self.path)

# Custom sink — any class with a write(df, trigger=None) method
class ConsoleSink:
    def write(self, df, trigger=None):
        df.show()

# Plug them in:
MyBatchJob(config, input_source=ParquetSource("/data"), output_sink=ConsoleSink()).run()
```

Built-in implementations: `DeltaBatchSource`, `DeltaStreamingSource`, `DeltaBatchSink`, `DeltaStreamingSink` in `src.core.io`.

## Project Structure

```
src/
  core/               # Framework — base classes, I/O, schemas, utilities
    base/             # SparkApp, SparkBatchJob, SparkStreamingJob
    io/               # InputSource, OutputSink protocols + Delta implementations
    schemas/          # SparkSchema (dataclass -> StructType bridge)
    transformations/  # Reusable DataFrame transforms
    utils/            # Config, logging, environment, SparkSession
  examples/           # Reference jobs (batch + streaming)
  feature_store/      # Application — transaction feature computation
  monitoring/         # Application — ML model inference monitoring
```

See [docs/architecture.md](docs/architecture.md) for the full design.

## Pipeline Lifecycle

Every job follows this pipeline:

```
setup() -> read_input -> pre_process -> compute -> write_output -> post_process -> cleanup()
```

- `setup()` / `cleanup()` — lifecycle hooks (override for init/teardown logic)
- Each stage is timed and logged automatically
- Failures log which stage failed before re-raising
- `log_row_counts=True` enables row count logging (off by default to avoid extra evaluation)

## Configuration

Jobs are configured via YAML + Pydantic validation:

```yaml
# conf/dev/my_job.yaml
job_name: my_job
env: dev                           # must be: prod, staging, dev, local, or ci
source_path: /mnt/raw/events
target_path: /mnt/curated/events
checkpoint_path: /mnt/checkpoints/my_job  # required for streaming
extra:                             # app-specific parameters
  window_duration: "1 hour"
```

## Development

```bash
make install       # Install deps + pre-commit hooks
make test          # Run all tests with coverage
make test-fast     # Skip slow/integration tests
make lint          # Ruff + mypy
make format        # Auto-format
make build         # Build wheel
make publish       # Build + upload to S3
```

## Deployment

Jobs deploy as a Python wheel to Databricks via `python_wheel_task`. See [docs/deployment-guide.md](docs/deployment-guide.md) for the full walkthrough.

## Documentation

- [Architecture](docs/architecture.md) — design patterns, class hierarchy, how to add new applications
- [Deployment Guide](docs/deployment-guide.md) — build, publish, Databricks + Airflow setup
- [Feature Store](docs/feature-store.md) — transaction feature computation (UserFeatures, VelocityFeatures)
- [Monitoring](docs/monitoring.md) — ML model inference monitoring with pluggable metrics
