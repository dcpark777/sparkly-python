"""Extendable base classes for Spark applications."""

from src.core.base.output_sink import OutputSink
from src.core.base.spark_app import SparkApp
from src.core.base.spark_batch_job import SparkBatchJob
from src.core.base.spark_streaming_job import SparkStreamingJob

__all__ = ["OutputSink", "SparkApp", "SparkBatchJob", "SparkStreamingJob"]
