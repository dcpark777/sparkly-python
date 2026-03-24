# Deployment Guide: Feature Store Streaming Job

This guide covers building, deploying, and running `feature_streaming_job.py` on Databricks via Airflow.

## Prerequisites

- [uv](https://docs.astral.sh/uv/) installed locally
- AWS CLI configured (`aws configure`)
- Airflow with `apache-airflow-providers-databricks` installed
- Databricks workspace with a configured Airflow connection (`databricks_default`)

## 1. Build

Build the wheel from the project root:

```bash
cd sparkly-python

# Run tests first
make test

# Build the wheel
make build
# -> dist/sparkly_python-0.1.0-py3-none-any.whl
```

The wheel packages all code under `src/` — framework (`core/`), examples, and applications (`feature_store/`).

## 2. Publish to S3

Upload the wheel to your S3 artifact bucket:

```bash
make publish S3_BUCKET=s3://your-datalake/wheels

# Or manually:
aws s3 cp dist/sparkly_python-0.1.0-py3-none-any.whl s3://your-datalake/wheels/
```

Also upload the production config:

```bash
aws s3 cp conf/prod/feature_store_streaming.yaml s3://your-datalake/configs/
```

## 3. Databricks Job Configuration

Create `deployment/databricks/feature_store_streaming_job.json`:

```json
{
  "name": "sparkly-feature-store-streaming",
  "tasks": [
    {
      "task_key": "run_feature_stream",
      "spark_python_task": {
        "python_file": "src/feature_store/streaming/feature_streaming_job.py",
        "parameters": ["--config", "conf/prod/feature_store_streaming.yaml"]
      },
      "new_cluster": {
        "spark_version": "14.3.x-scala2.12",
        "node_type_id": "Standard_DS3_v2",
        "num_workers": 2
      },
      "libraries": [
        {
          "whl": "s3://your-datalake/wheels/sparkly_python-0.1.0-py3-none-any.whl"
        }
      ]
    }
  ],
  "continuous": {
    "pause_status": "UNPAUSED"
  }
}
```

Key points:
- The **wheel** is installed as a cluster library — this makes all `src.*` imports available
- The **python_file** is the entry point script (has `main()` with argparse)
- The **config** path is relative to the Databricks workspace or DBFS

## 4. Airflow DAG

Create an Airflow DAG that submits the job to Databricks:

```python
"""Airflow DAG: Feature Store Streaming Job on Databricks."""

from datetime import datetime

from airflow import DAG
from airflow.providers.databricks.operators.databricks import (
    DatabricksSubmitRunOperator,
)

WHEEL_PATH = "s3://your-datalake/wheels/sparkly_python-0.1.0-py3-none-any.whl"
CONFIG_PATH = "/dbfs/configs/feature_store_streaming.yaml"

with DAG(
    dag_id="feature_store_streaming",
    schedule="@continuous",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["feature-store", "streaming"],
):
    submit_feature_job = DatabricksSubmitRunOperator(
        task_id="run_feature_streaming",
        databricks_conn_id="databricks_default",
        new_cluster={
            "spark_version": "14.3.x-scala2.12",
            "node_type_id": "Standard_DS3_v2",
            "num_workers": 2,
        },
        libraries=[
            {"whl": WHEEL_PATH},
        ],
        spark_python_task={
            "python_file": WHEEL_PATH.replace(
                "sparkly_python-0.1.0-py3-none-any.whl",
                "feature_streaming_job.py",
            ),
            "parameters": ["--config", CONFIG_PATH],
        },
    )
```

### Alternative: Use DatabricksRunNowOperator

If you prefer to register the job once in Databricks and trigger it from Airflow:

```python
from airflow.providers.databricks.operators.databricks import (
    DatabricksRunNowOperator,
)

trigger_feature_job = DatabricksRunNowOperator(
    task_id="trigger_feature_streaming",
    databricks_conn_id="databricks_default",
    job_name="sparkly-feature-store-streaming",  # matches the registered job name
)
```

This approach separates job definition (Databricks) from scheduling (Airflow).

## 5. Environment-Specific Configs

| Environment | Config Path | Source | Target |
|-------------|-------------|--------|--------|
| dev | `conf/dev/feature_store_streaming.yaml` | `/mnt/raw/transactions` | `/mnt/features/user_features` |
| staging | `conf/staging/feature_store_streaming.yaml` | `abfss://raw@stgdatalake...` | `abfss://features@stgdatalake...` |
| prod | `conf/prod/feature_store_streaming.yaml` | `abfss://raw@proddatalake...` | `abfss://features@proddatalake...` |

## 6. End-to-End Deployment Steps

```
1. make test                              # verify all tests pass
2. make build                             # build wheel
3. make publish S3_BUCKET=s3://...        # upload wheel to S3
4. Upload config to DBFS or S3            # environment-specific YAML
5. Register job in Databricks             # via API, CLI, or Terraform
6. Deploy Airflow DAG                     # copy DAG file to Airflow DAGs folder
7. Trigger or wait for schedule           # Airflow handles the rest
```

## 7. Monitoring

- **Airflow UI**: DAG run status, task logs, retry history
- **Databricks UI**: Spark UI, driver logs, streaming query progress
- **Streaming metrics**: Check `StreamingQueryListener` or Databricks SQL for:
  - Input rows/sec
  - Processing time per batch
  - Watermark delay

## 8. Troubleshooting

| Symptom | Cause | Fix |
|---------|-------|-----|
| `ModuleNotFoundError: src.core` | Wheel not installed on cluster | Verify wheel is in `libraries` |
| `FileNotFoundException: conf/prod/...` | Config not on DBFS | Upload config to DBFS or use absolute path |
| Job starts then immediately stops | `availableNow` trigger (processes once) | Feature job uses `processingTime: 30 seconds` — check config |
| `StreamingQueryException` | Schema mismatch on source | Verify source Delta table matches Transaction schema |
| Checkpoint errors after code change | Incompatible state | Delete checkpoint dir and restart (causes reprocessing) |
