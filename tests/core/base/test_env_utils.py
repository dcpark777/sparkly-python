"""Tests for EnvUtils."""

from src.core.utils.env import EnvUtils


class TestGetEnv:
    def test_defaults_to_local(self, monkeypatch) -> None:
        monkeypatch.delenv("ENV", raising=False)
        assert EnvUtils.get_env() == "local"

    def test_reads_env_var(self, monkeypatch) -> None:
        monkeypatch.setenv("ENV", "prod")
        assert EnvUtils.get_env() == "prod"


class TestConfigEnv:
    def test_falls_back_to_env(self, monkeypatch) -> None:
        monkeypatch.delenv("CONFIG_ENV", raising=False)
        monkeypatch.setenv("ENV", "staging")
        assert EnvUtils.config_env() == "staging"

    def test_prefers_config_env(self, monkeypatch) -> None:
        monkeypatch.setenv("CONFIG_ENV", "prod")
        monkeypatch.setenv("ENV", "dev")
        assert EnvUtils.config_env() == "prod"


class TestEnvironmentChecks:
    def test_is_prod(self, monkeypatch) -> None:
        monkeypatch.setenv("ENV", "prod")
        assert EnvUtils.is_prod() is True
        assert EnvUtils.is_local() is False

    def test_is_staging(self, monkeypatch) -> None:
        monkeypatch.setenv("ENV", "staging")
        assert EnvUtils.is_staging() is True

    def test_is_dev(self, monkeypatch) -> None:
        monkeypatch.setenv("ENV", "dev")
        assert EnvUtils.is_dev() is True

    def test_is_local(self, monkeypatch) -> None:
        monkeypatch.delenv("ENV", raising=False)
        assert EnvUtils.is_local() is True

    def test_is_ci(self, monkeypatch) -> None:
        monkeypatch.setenv("ENV", "ci")
        assert EnvUtils.is_ci() is True
