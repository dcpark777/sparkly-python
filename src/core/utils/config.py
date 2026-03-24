"""Configuration loader for job parameters."""

from pathlib import Path

import yaml
from pydantic import BaseModel


class JobConfig(BaseModel):
    """Base configuration for all Spark jobs."""

    job_name: str
    env: str = "dev"
    source_path: str
    target_path: str
    checkpoint_path: str | None = None
    extra: dict = {}


def load_config(config_path: str | Path) -> JobConfig:
    """Load job configuration from a YAML file."""
    path = Path(config_path)
    with open(path) as f:
        raw = yaml.safe_load(f)
    return JobConfig(**raw)


def load_config_from_dbutils(dbutils, key: str = "job_config") -> JobConfig:
    """Load configuration passed via Databricks widget parameters."""
    raw = dbutils.widgets.get(key)
    return JobConfig.model_validate_json(raw)
