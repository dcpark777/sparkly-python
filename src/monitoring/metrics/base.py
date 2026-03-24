"""Base class for monitoring metric plugins."""

from abc import ABC, abstractmethod

from pyspark.sql import DataFrame


class MetricPlugin(ABC):
    """Abstract base for all monitoring metrics.

    Each metric provides two compute methods:
    - ``compute`` for streaming (uses withWatermark)
    - ``compute_batch`` for batch (no watermark)

    Both must return a DataFrame matching the MonitoringResult schema.
    """

    @abstractmethod
    def name(self) -> str:
        """Unique metric identifier. Must match the YAML config key."""
        ...

    @abstractmethod
    def compute(
        self,
        df: DataFrame,
        window_duration: str,
        slide_duration: str,
        watermark: str,
        params: dict,
    ) -> DataFrame:
        """Compute metric from a streaming inference log DataFrame.

        Args:
            df: Streaming DataFrame matching InferenceLog schema.
            window_duration: Window size, e.g. "1 hour".
            slide_duration: Slide interval, e.g. "15 minutes".
            watermark: Watermark duration, e.g. "10 minutes".
            params: Metric-specific parameters from YAML config.

        Returns:
            DataFrame with MonitoringResult columns.
        """
        ...

    @abstractmethod
    def compute_batch(
        self,
        df: DataFrame,
        window_duration: str,
        slide_duration: str,
        params: dict,
    ) -> DataFrame:
        """Compute metric from a batch inference log DataFrame.

        Same as ``compute`` but without watermark (batch mode).
        """
        ...
