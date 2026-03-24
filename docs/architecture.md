# Architecture

## Overview

sparkly-python is a PySpark framework for building batch and streaming data pipelines on Databricks. It mirrors the Scala `sparkly` core library, providing base classes, schema management, and utilities that applications build on.

## Project Structure

```
sparkly-python/
├── src/
│   ├── core/                  # Framework — the foundation everything builds on
│   │   ├── base/              # Abstract job classes and protocols
│   │   ├── schemas/           # SparkSchema base class (dataclass → StructType)
│   │   ├── transformations/   # Reusable DataFrame transformations
│   │   └── utils/             # Config, logging, environment, SparkSession
│   ├── examples/              # Reference implementations showing how to use core
│   │   ├── batch/             # Function-based and class-based batch job examples
│   │   └── streaming/         # Function-based and class-based streaming examples
│   ├── feature_store/         # Application — streaming feature computation
│   │   ├── schemas.py         # UserFeatures output schema
│   │   ├── transformations.py # Feature computation logic
│   │   └── streaming/         # FeatureStreamingJob
│   └── monitoring/            # Application — ML model inference monitoring
│       ├── schemas.py         # InferenceLog input, MonitoringResult output
│       ├── config.py          # MonitoringConfig (window, metrics, params)
│       ├── transformations.py # apply_metrics_batch / apply_metrics_streaming
│       ├── metrics/           # Pluggable metric plugins (registry pattern)
│       ├── batch/             # MonitoringBatchJob
│       └── streaming/         # MonitoringStreamingJob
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
| **Framework** | `src/core/` | Base classes, schemas, utilities | Rarely — stable foundation |
| **Examples** | `src/examples/` | Reference jobs demonstrating patterns | Occasionally — updated with framework |
| **Applications** | `src/feature_store/`, `src/monitoring/` | Real business logic | Frequently — where active work happens |

## Class Hierarchy

```
SparkApp (abstract)                      # Pipeline template: read → pre_process → compute → write → post_process
├── SparkBatchJob                        # Batch specialization: read_input → compute_batch → write_batch_output
│   └── MonitoringBatchJob               # Application: batch ML model monitoring
└── SparkStreamingJob                    # Streaming specialization: read_input → compute_streaming → write_streaming_output
    ├── FeatureStreamingJob              # Application: computes user features from transactions
    └── MonitoringStreamingJob           # Application: streaming ML model monitoring
```

### SparkApp — Template Method Pattern

`SparkApp` defines the pipeline structure. Subclasses override specific steps:

```python
class SparkApp(ABC):
    def run_all(self):
        df = self.read_input()       # abstract — you implement this
        df = self.pre_process(df)    # hook — default no-op
        df = self.compute(df)        # abstract — you implement this
        self.write_output(df)        # abstract — you implement this
        self.post_process(df)        # hook — default no-op
```

`SparkBatchJob` and `SparkStreamingJob` provide domain-specific method names (`compute_batch`, `compute_streaming`) and wire them into the pipeline.

### OutputSink — Protocol (Structural Subtyping)

`OutputSink` defines a pluggable interface for streaming output using Python's `Protocol`:

```python
@runtime_checkable
class OutputSink(Protocol):
    def write(self, df: DataFrame, trigger: dict | None = None) -> StreamingQuery: ...
```

Any class with a matching `write` method satisfies the protocol — no inheritance required. This enables duck typing with type-checker support. `SparkStreamingJob.__init__` validates conformance at construction time via `isinstance()`.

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
schema = UserFeatures.spark_schema()   # → StructType([StructField("user_id", StringType()), ...])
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

### 1. Template Method (SparkApp)
The pipeline structure is fixed; subclasses override specific steps. This ensures consistent lifecycle management (logging, error handling, cleanup) across all jobs.

### 2. Protocol / Structural Subtyping (OutputSink)
Uses Python's `Protocol` instead of ABC for the sink interface. Enables duck typing with static type safety. Runtime conformance checked via `@runtime_checkable` + `isinstance()`.

### 3. Lazy Imports (SparkSchema)
PySpark imports are deferred to method call time, not module import time. This means `SparkSchema` subclasses work as plain dataclasses in non-Spark environments (FastAPI, tests, CLI tools).

### 4. Pure Transformations
Business logic is expressed as pure functions (`DataFrame → DataFrame`). This makes transformations independently testable, composable, and reusable across batch and streaming contexts.

### 5. Configuration as Code
Pydantic models validate config structure. YAML files are environment-specific (`conf/dev/`, `conf/staging/`, `conf/prod/`). Config is loaded by the job entry point and passed to the constructor.

## Configuration

### JobConfig (Pydantic)

```python
class JobConfig(BaseModel):
    job_name: str
    env: str
    source_path: str
    target_path: str
    checkpoint_path: str = ""
    extra: dict = {}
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

`EnvUtils` detects the runtime environment (`prod`, `staging`, `dev`, `local`, `ci`) from environment variables. On Databricks, config can also be loaded from notebook widgets via `load_config_from_dbutils()`.

## Adding a New Application

1. Create the package:
   ```
   src/my_app/
   ├── __init__.py
   ├── schemas.py           # Domain schemas extending SparkSchema
   ├── transformations.py   # Pure DataFrame functions
   └── streaming/           # or batch/
       ├── __init__.py
       └── my_job.py        # SparkStreamingJob or SparkBatchJob subclass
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
   from src.core.base import SparkBatchJob  # or SparkStreamingJob

   class MyJob(SparkBatchJob):
       def read_input(self) -> DataFrame: ...
       def compute_batch(self, df: DataFrame) -> DataFrame: ...
   ```

5. Add entry point to `pyproject.toml`:
   ```toml
   [project.scripts]
   sparkly-my-app = "src.my_app.streaming.my_job:main"
   ```

6. Add config: `conf/dev/my_app.yaml`
7. Add tests: `tests/my_app/test_transformations.py`
8. Add deployment config using `python_wheel_task`:
   ```
   deployment/databricks/my_app_job.json
   ```
   The `entry_point` must match the key you added to `pyproject.toml [project.scripts]` (e.g., `sparkly-my-app`). See the [Deployment](#deployment) section for the full config structure.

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

All Databricks jobs use `python_wheel_task`, which installs the project wheel and invokes the same `project.scripts` entry points used locally. This ensures a single execution path across all environments — no separate scripts to maintain on DBFS.

```
Developer → make test → make build → make publish → S3 (wheel)
                                                        ↓
Airflow DAG → DatabricksSubmitRunOperator → Databricks Cluster
                                                        ↓
                                              Installs wheel + deps
                                                        ↓
                                              Calls entry point (e.g. sparkly-monitoring-batch)
                                                        ↓
                                              main() loads YAML config
                                                        ↓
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

- `entry_point` must match a key in `pyproject.toml [project.scripts]`
- `package_name` uses underscores (`sparkly_python`), matching the installed package name
- The wheel URL must point to the version published by `make publish`

### Entry Points

| Entry Point | Job |
|-------------|-----|
| `sparkly-batch` | Example batch job |
| `sparkly-stream` | Example streaming job |
| `sparkly-feature-store` | Feature store streaming |
| `sparkly-monitoring-batch` | Monitoring batch |
| `sparkly-monitoring-stream` | Monitoring streaming |

See [deployment-guide.md](deployment-guide.md) for step-by-step instructions.
