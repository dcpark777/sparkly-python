"""Metric plugin registry — config-driven metric selection."""

from src.monitoring.metrics.base import MetricPlugin

_REGISTRY: dict[str, type[MetricPlugin]] = {}


def register_metric(cls: type[MetricPlugin]) -> type[MetricPlugin]:
    """Class decorator that registers a MetricPlugin by its name."""
    instance = cls()
    _REGISTRY[instance.name()] = cls
    return cls


def get_metric(name: str) -> MetricPlugin:
    """Instantiate a registered metric by name."""
    if name not in _REGISTRY:
        available = sorted(_REGISTRY.keys())
        raise ValueError(f"Unknown metric: {name!r}. Available: {available}")
    return _REGISTRY[name]()


def get_metrics(names: list[str]) -> list[MetricPlugin]:
    """Instantiate multiple registered metrics by name."""
    return [get_metric(n) for n in names]
