"""Environment detection utility.

Provides environment-aware configuration loading and runtime detection,
mirroring the Scala EnvUtils object from sparkly core.
"""

import os


class EnvUtils:
    """Environment detection utility."""

    ENV_PROD = "prod"
    ENV_STAGING = "staging"
    ENV_DEV = "dev"
    ENV_LOCAL = "local"
    ENV_CI = "ci"

    @staticmethod
    def get_env() -> str:
        """Current environment from ENV var, defaults to 'local'."""
        return os.environ.get("ENV", EnvUtils.ENV_LOCAL)

    @staticmethod
    def config_env() -> str:
        """Config environment from CONFIG_ENV, falls back to ENV."""
        return os.environ.get("CONFIG_ENV", EnvUtils.get_env())

    @staticmethod
    def is_prod() -> bool:
        return EnvUtils.get_env() == EnvUtils.ENV_PROD

    @staticmethod
    def is_staging() -> bool:
        return EnvUtils.get_env() == EnvUtils.ENV_STAGING

    @staticmethod
    def is_dev() -> bool:
        return EnvUtils.get_env() == EnvUtils.ENV_DEV

    @staticmethod
    def is_local() -> bool:
        return EnvUtils.get_env() == EnvUtils.ENV_LOCAL

    @staticmethod
    def is_ci() -> bool:
        return EnvUtils.get_env() == EnvUtils.ENV_CI
