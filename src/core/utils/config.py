"""Configuration loader for job parameters."""

from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, field_validator


class JobConfig(BaseModel):
    """Base configuration for all Spark jobs."""

    job_name: str
    env: Literal["prod", "staging", "dev", "local", "ci"] = "dev"
    source_path: str
    target_path: str
    checkpoint_path: str | None = None
    extra: dict = {}

    @field_validator("job_name")
    @classmethod
    def job_name_not_empty(cls, v: str) -> str:
        if not v.strip():
            raise ValueError("job_name must not be empty")
        return v

    @field_validator("source_path", "target_path")
    @classmethod
    def paths_not_empty(cls, v: str) -> str:
        if not v.strip():
            raise ValueError("path must not be empty")
        return v


def load_config(config_path: str | Path) -> JobConfig:
    """Load job configuration from a YAML file."""
    path = Path(config_path)
    if not path.exists():
        raise FileNotFoundError(f"Config file not found: {path}")
    with open(path) as f:
        raw = yaml.safe_load(f)
    if not isinstance(raw, dict):
        raise ValueError(f"Config file must contain a YAML mapping, got {type(raw).__name__}")
    return JobConfig(**raw)


def load_config_from_dbutils(dbutils, key: str = "job_config") -> JobConfig:
    """Load configuration passed via Databricks widget parameters."""
    raw = dbutils.widgets.get(key)
    return JobConfig.model_validate_json(raw)
