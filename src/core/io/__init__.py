"""Pluggable I/O protocols and built-in implementations."""

from src.core.io.delta_sink import DeltaBatchSink, DeltaStreamingSink
from src.core.io.delta_source import DeltaBatchSource, DeltaStreamingSource
from src.core.io.input_source import InputSource
from src.core.io.output_sink import OutputSink

__all__ = [
    "InputSource",
    "OutputSink",
    "DeltaBatchSource",
    "DeltaStreamingSource",
    "DeltaBatchSink",
    "DeltaStreamingSink",
]
