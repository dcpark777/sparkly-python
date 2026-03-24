"""Tests for JobConfig validation and config loading."""

import tempfile
from pathlib import Path

import pytest
from pydantic import ValidationError

from src.core.utils.config import JobConfig, load_config


class TestJobConfigValidation:
    def test_valid_config(self) -> None:
        config = JobConfig(job_name="test", env="dev", source_path="/in", target_path="/out")
        assert config.job_name == "test"
        assert config.env == "dev"

    def test_default_env(self) -> None:
        config = JobConfig(job_name="test", source_path="/in", target_path="/out")
        assert config.env == "dev"

    def test_all_valid_envs(self) -> None:
        for env in ("prod", "staging", "dev", "local", "ci"):
            config = JobConfig(job_name="test", env=env, source_path="/in", target_path="/out")
            assert config.env == env

    def test_invalid_env_raises(self) -> None:
        with pytest.raises(ValidationError, match="Input should be"):
            JobConfig(job_name="test", env="fake", source_path="/in", target_path="/out")

    def test_empty_job_name_raises(self) -> None:
        with pytest.raises(ValidationError, match="job_name must not be empty"):
            JobConfig(job_name="", source_path="/in", target_path="/out")

    def test_whitespace_job_name_raises(self) -> None:
        with pytest.raises(ValidationError, match="job_name must not be empty"):
            JobConfig(job_name="   ", source_path="/in", target_path="/out")

    def test_empty_source_path_raises(self) -> None:
        with pytest.raises(ValidationError, match="path must not be empty"):
            JobConfig(job_name="test", source_path="", target_path="/out")

    def test_empty_target_path_raises(self) -> None:
        with pytest.raises(ValidationError, match="path must not be empty"):
            JobConfig(job_name="test", source_path="/in", target_path="")

    def test_extra_defaults_to_empty_dict(self) -> None:
        config = JobConfig(job_name="test", source_path="/in", target_path="/out")
        assert config.extra == {}

    def test_checkpoint_path_optional(self) -> None:
        config = JobConfig(job_name="test", source_path="/in", target_path="/out")
        assert config.checkpoint_path is None


class TestLoadConfig:
    def test_loads_valid_yaml(self, tmp_path: Path) -> None:
        config_file = tmp_path / "config.yaml"
        config_file.write_text("job_name: test\nsource_path: /in\ntarget_path: /out\n")
        config = load_config(config_file)
        assert config.job_name == "test"

    def test_missing_file_raises(self) -> None:
        with pytest.raises(FileNotFoundError, match="Config file not found"):
            load_config("/nonexistent/config.yaml")

    def test_non_dict_yaml_raises(self, tmp_path: Path) -> None:
        config_file = tmp_path / "config.yaml"
        config_file.write_text("- item1\n- item2\n")
        with pytest.raises(ValueError, match="YAML mapping"):
            load_config(config_file)

    def test_invalid_yaml_content_raises(self, tmp_path: Path) -> None:
        config_file = tmp_path / "config.yaml"
        config_file.write_text("job_name: test\nsource_path: /in\n")  # missing target_path
        with pytest.raises(ValidationError):
            load_config(config_file)
