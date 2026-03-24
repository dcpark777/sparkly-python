# Architecture

## Overview

sparkly-python is a PySpark framework for building batch and streaming data pipelines on Databricks. It mirrors the Scala `sparkly` core library, providing base classes, pluggable I/O, schema management, and utilities that applications build on.

## Project Structure

```
sparkly-python/
├── src/
│   ├── core/                  # Framework — the foundation everything builds on
│   │   ├── base/              # SparkApp, SparkBatchJob, SparkStreamingJob
│   │   ├── io/                # InputSource, OutputSink protocols + Delta implementations
│   │   ├── schemas/           # SparkSchema base class (dataclass -> StructType)
│   │   ├── transformations/   # Reusable DataFrame transformations
│   │   └── utils/             # Config, logging, environment, SparkSession
│   ├── examples/              # Reference implementations showing how to use core
│   │   ├── batch/             # Function-based and class-based batch job examples
│   │   └── streaming/         # Function-based and class-based streaming examples
│   ├── feature_store/         # Application — transaction feature computation
│   │   ├── batch/             # VelocityBatchJob
│   │   ├── streaming/         # FeatureStreamingJob, VelocityStreamingJob
│   │   ├── schemas.py         # UserFeatures, VelocityFeatures
│   │   └── transformations.py # Feature computation logic
│   └── monitoring/            # Application — ML model inference monitoring
│       ├── batch/             # MonitoringBatchJob
│       ├── streaming/         # MonitoringStreamingJob
│       ├── metrics/           # Pluggable metric plugins (registry pattern)
│       ├── schemas.py         # InferenceLog input, MonitoringResult output
│       ├── config.py          # MonitoringConfig (window, metrics, params)
│       └── transformations.py # apply_metrics_batch / apply_metrics_streaming
├── tests/                     # Mirrors src/ structure
├── conf/                      # Environment-specific YAML configs
│   ├── dev/
│   ├── staging/
│   └── prod/
├── deployment/
│   ├── databricks/            # Databricks job JSON definitions
│   └── docker/                # Container image for local/CI
├── docs/                      # Architecture and deployment guides
├── pyproject.toml             # Package metadata, dependencies, entry points
├── Makefile                   # Build, test, lint, publish targets
└── uv.lock                    # Deterministic dependency lockfile
```

### The Three Layers

| Layer | Directory | Purpose | Changes how often |
|-------|-----------|---------|-------------------|
| **Framework** | `src/core/` | Base classes, I/O protocols, schemas, utilities | Rarely — stable foundation |
| **Examples** | `src/examples/` | Reference jobs demonstrating patterns | Occasionally — updated with framework |
| **Applications** | `src/feature_store/`, `src/monitoring/` | Real business logic | Frequently — where active work happens |

## Class Hierarchy

```
SparkApp (abstract)                      # Shared infrastructure: SparkSession, config, logging
├── SparkBatchJob                        # Batch pipeline: setup -> read -> compute -> write -> cleanup
│   ├── ExampleBatchJob                  # Reference: pluggable I/O with DeltaBatchSource/Sink
│   ├── VelocityBatchJob                 # Application: batch velocity features
│   └── MonitoringBatchJob               # Application: batch ML model monitoring
└── SparkStreamingJob                    # Streaming pipeline: same stages + trigger, await, stop
    ├── ExampleStreamingJob              # Reference: pluggable I/O with DeltaStreamingSource/Sink
    ├── FeatureStreamingJob              # Application: streaming user features
    ├── VelocityStreamingJob             # Application: streaming velocity features
    └── MonitoringStreamingJob           # Application: streaming ML model monitoring
```

### SparkApp — Shared Infrastructure

`SparkApp` provides infrastructure shared by all jobs: lazy `SparkSession` creation, `JobConfig`, and logging. It does **not** define the pipeline — that's the responsibility of `SparkBatchJob` and `SparkStreamingJob`.

```python
class SparkApp(ABC):
    config: JobConfig          # Validated configuration
    logger: Logger             # Structured logger
    spark: SparkSession        # Lazy — created on first access
```

### SparkBatchJob / SparkStreamingJob — Pipeline Owners

Each job type owns its pipeline and provides:

- **Pluggable I/O** — accept `InputSource` and `OutputSink` via constructor
- **Lifecycle hooks** — `setup()` before pipeline, `cleanup()` in finally block
- **Stage metrics** — every stage is timed; opt-in row count logging via `log_row_counts=True`
- **Error context** — failures log which stage failed before re-raising

```python
class SparkBatchJob(SparkApp):
    def run(self):
        self.setup()                          # lifecycle hook
        try:
            self.run_all()                    # read -> pre_process -> compute -> write -> post_process
        finally:
            self.cleanup()                    # lifecycle hook

    # Each stage in run_all() is wrapped by _run_stage() which provides:
    # - Timing (always logged)
    # - Row counts (logged when log_row_counts=True)
    # - Error context (logs which stage failed)
```

Streaming adds trigger configuration, `await_termination()`, and `stop()`:

```python
class SparkStreamingJob(SparkApp):
    def run(self):
        self.setup()
        try:
            self.run_all()
            self.await_termination()
        finally:
            self.stop()
            self.cleanup()
```

### Two Ways to Wire I/O

**Option 1: Pluggable sources/sinks** (recommended for simple I/O)

```python
class MyJob(SparkBatchJob):
    def compute(self, df: DataFrame) -> DataFrame:
        return df.filter(df["status"] == "active")

MyJob(
    config,
    input_source=DeltaBatchSource("/mnt/raw/events"),
    output_sink=DeltaBatchSink("/mnt/curated/events"),
).run()
```

**Option 2: Override methods** (for custom logic)

```python
class MyJob(SparkBatchJob):
    @override
    def read_input(self) -> DataFrame:
        return self.spark.read.format("delta").load(self.config.source_path)

    def compute(self, df: DataFrame) -> DataFrame:
        return df.filter(df["status"] == "active")

    @override
    def write_output(self, df: DataFrame) -> None:
        df.write.format("delta").mode("append").save(self.config.target_path)
```

Both approaches can be mixed — e.g., use `InputSource` for reading but override `write_output` for custom write logic.

### InputSource & OutputSink — Protocol (Structural Subtyping)

I/O protocols live in `src/core/io/` and use Python's `Protocol` (PEP 544). Any class with the right method signature satisfies the protocol — no inheritance required.

```python
@runtime_checkable
class InputSource(Protocol):
    def read(self, spark: SparkSession) -> DataFrame: ...

@runtime_checkable
class OutputSink(Protocol):
    def write(self, df: DataFrame, trigger: dict | None = None) -> StreamingQuery | None: ...
```

Built-in Delta implementations:

| Class | Mode | Default behavior |
|-------|------|-----------------|
| `DeltaBatchSource` | Batch | `spark.read.format("delta").load(path)` |
| `DeltaStreamingSource` | Streaming | `spark.readStream.format("delta").load(path)` |
| `DeltaBatchSink` | Batch | `df.write.format("delta").mode("overwrite").save(path)` |
| `DeltaStreamingSink` | Streaming | `df.writeStream.format("delta").outputMode("append")...` |

All accept an `options` dict for additional Spark configuration.

## SparkSchema — Dataclass-to-StructType Bridge

`SparkSchema` is a base dataclass that auto-generates PySpark `StructType` from Python type hints:

```python
@dataclass
class UserFeatures(SparkSchema):
    user_id: str
    tx_count_1h: int
    amount_avg_24h: float
    computed_at: datetime

# Works anywhere as a plain dataclass
features = UserFeatures("u_100", 5, 50.0, datetime.now())
features.to_json()

# Generates PySpark schema when needed
schema = UserFeatures.spark_schema()   # -> StructType([StructField("user_id", StringType()), ...])
df = UserFeatures.create_df(spark, [features])
```

### Type Mapping

| Python Type | Spark Type |
|------------|------------|
| `str` | `StringType` |
| `int` | `LongType` |
| `float` | `DoubleType` |
| `bool` | `BooleanType` |
| `datetime` | `TimestampType` |
| `date` | `DateType` |
| `list[X]` | `ArrayType(X)` |
| `dict[K, V]` | `MapType(K, V)` |
| `X \| None` | nullable field |

Extend `_get_type_map()` in a subclass to add custom type mappings.

## Design Patterns

### 1. Infrastructure / Pipeline Separation
`SparkApp` owns infrastructure (session, config, logging). `SparkBatchJob` and `SparkStreamingJob` own the pipeline. This avoids unnecessary abstraction layers — each job type defines exactly the pipeline it needs.

### 2. Protocol / Structural Subtyping (InputSource, OutputSink)
Uses Python's `Protocol` instead of ABC for I/O interfaces. Enables duck typing with static type safety. Runtime conformance checked via `@runtime_checkable` + `isinstance()`.

### 3. Lazy Imports (SparkSchema)
PySpark imports are deferred to method call time, not module import time. This means `SparkSchema` subclasses work as plain dataclasses in non-Spark environments (FastAPI, tests, CLI tools).

### 4. Pure Transformations
Business logic is expressed as pure functions (`DataFrame -> DataFrame`). This makes transformations independently testable, composable, and reusable across batch and streaming contexts.

### 5. Configuration as Code
Pydantic models validate config structure. `env` is restricted to `Literal["prod", "staging", "dev", "local", "ci"]`. Paths are validated non-empty. YAML files are environment-specific (`conf/dev/`, `conf/staging/`, `conf/prod/`).

### 6. @override Decorator (Python 3.12)
All methods that override parent class methods use `@override` from `typing`. This catches typos in method names at static analysis time.

## Configuration

### JobConfig (Pydantic)

```python
class JobConfig(BaseModel):
    job_name: str                                                    # validated non-empty
    env: Literal["prod", "staging", "dev", "local", "ci"] = "dev"   # restricted
    source_path: str                                                 # validated non-empty
    target_path: str                                                 # validated non-empty
    checkpoint_path: str | None = None                               # required for streaming
    extra: dict = {}                                                 # app-specific parameters
```

### YAML Config Files

```yaml
# conf/dev/feature_store_streaming.yaml
job_name: feature_store_streaming
env: dev
source_path: /mnt/raw/transactions
target_path: /mnt/features/user_features
checkpoint_path: /mnt/checkpoints/feature_store_streaming
```

### Environment Detection

`EnvUtils` detects the runtime environment from environment variables. On Databricks, config can also be loaded from notebook widgets via `load_config_from_dbutils()`.

## Adding a New Application

1. Create the package:
   ```
   src/my_app/
   ├── __init__.py
   ├── schemas.py           # Domain schemas extending SparkSchema
   ├── transformations.py   # Pure DataFrame functions
   └── batch/               # or streaming/
       ├── __init__.py
       └── my_job.py        # SparkBatchJob or SparkStreamingJob subclass
   ```

2. Define schemas:
   ```python
   from src.core.schemas import SparkSchema

   @dataclass
   class MyOutput(SparkSchema):
       id: str
       value: float
       computed_at: datetime
   ```

3. Write transformations as pure functions:
   ```python
   def compute_my_feature(df: DataFrame) -> DataFrame:
       return df.groupBy("id").agg(F.sum("amount").alias("value"))
   ```

4. Create the job:
   ```python
   from typing import override
   from src.core.base import SparkBatchJob

   class MyJob(SparkBatchJob):
       @override
       def read_input(self) -> DataFrame:
           return self.spark.read.format("delta").load(self.config.source_path)

       @override
       def compute(self, df: DataFrame) -> DataFrame:
           return compute_my_feature(df)
   ```

   Or with pluggable I/O (no need to override `read_input`/`write_output`):
   ```python
   class MyJob(SparkBatchJob):
       @override
       def compute(self, df: DataFrame) -> DataFrame:
           return compute_my_feature(df)

   # In main():
   MyJob(
       config,
       input_source=DeltaBatchSource(config.source_path),
       output_sink=DeltaBatchSink(config.target_path),
   ).run()
   ```

5. Add entry point to `pyproject.toml`:
   ```toml
   [project.scripts]
   sparkly-my-app = "src.my_app.batch.my_job:main"
   ```

6. Add config: `conf/dev/my_app.yaml`
7. Add tests: `tests/my_app/test_transformations.py`
8. Add deployment config: `deployment/databricks/my_app_job.json`

## Tooling

| Tool | Purpose | Command |
|------|---------|---------|
| **uv** | Dependency management, venv, builds | `uv sync`, `uv build --wheel` |
| **pytest** | Testing with Spark session fixture | `make test` |
| **ruff** | Linting + formatting | `make lint`, `make format` |
| **mypy** | Static type checking | `make lint` (included) |
| **pre-commit** | Git hooks for quality gates | `make install` (sets up hooks) |

## Deployment

### How It Works

All Databricks jobs use `python_wheel_task`, which installs the project wheel and invokes the same `project.scripts` entry points used locally. This ensures a single execution path across all environments.

```
Developer -> make test -> make build -> make publish -> S3 (wheel)
                                                          |
Airflow DAG -> DatabricksSubmitRunOperator -> Databricks Cluster
                                                          |
                                                Installs wheel + deps
                                                          |
                                                Calls entry point (e.g. sparkly-monitoring-batch)
                                                          |
                                                main() loads YAML config
                                                          |
                                                Executes pipeline
```

### Databricks Job Config Structure

Each job config in `deployment/databricks/` uses this pattern:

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

### Entry Points

| Entry Point | Job |
|-------------|-----|
| `sparkly-batch-v2` | Example batch job (pluggable I/O) |
| `sparkly-stream-v2` | Example streaming job (pluggable I/O) |
| `sparkly-feature-store` | Feature store streaming |
| `sparkly-velocity-batch` | Velocity features batch |
| `sparkly-velocity-stream` | Velocity features streaming |
| `sparkly-monitoring-batch` | Monitoring batch |
| `sparkly-monitoring-stream` | Monitoring streaming |

See [deployment-guide.md](deployment-guide.md) for step-by-step instructions.
