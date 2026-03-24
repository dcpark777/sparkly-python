"""Tests for monitoring schemas."""

from datetime import datetime

from pyspark.sql.types import (
    DoubleType,
    MapType,
    StringType,
    TimestampType,
)

from src.monitoring.schemas import InferenceLog, MonitoringResult


class TestInferenceLogSchema:
    def test_spark_schema_fields(self):
        schema = InferenceLog.spark_schema()
        field_names = [f.name for f in schema.fields]
        assert field_names == [
            "request_id",
            "model_name",
            "model_version",
            "timestamp",
            "prediction",
            "latency_ms",
            "error_code",
            "features",
        ]

    def test_spark_schema_types(self):
        schema = InferenceLog.spark_schema()
        assert isinstance(schema["request_id"].dataType, StringType)
        assert isinstance(schema["timestamp"].dataType, TimestampType)
        assert isinstance(schema["prediction"].dataType, DoubleType)
        assert isinstance(schema["features"].dataType, MapType)

    def test_nullable_fields(self):
        schema = InferenceLog.spark_schema()
        assert schema["prediction"].nullable is True
        assert schema["latency_ms"].nullable is True
        assert schema["error_code"].nullable is True
        assert schema["features"].nullable is True
        assert schema["request_id"].nullable is False

    def test_to_dict(self):
        log = InferenceLog(
            request_id="req_001",
            model_name="fraud_detector",
            model_version="v2.1",
            timestamp=datetime(2025, 6, 15, 10, 0),
            prediction=0.85,
            latency_ms=12.5,
        )
        d = log.to_dict()
        assert d["request_id"] == "req_001"
        assert d["prediction"] == 0.85


class TestMonitoringResultSchema:
    def test_spark_schema_fields(self):
        schema = MonitoringResult.spark_schema()
        field_names = [f.name for f in schema.fields]
        assert field_names == [
            "model_name",
            "model_version",
            "metric_name",
            "window_start",
            "window_end",
            "metric_value",
            "dimensions",
            "details",
            "computed_at",
        ]

    def test_spark_schema_types(self):
        schema = MonitoringResult.spark_schema()
        assert isinstance(schema["metric_name"].dataType, StringType)
        assert isinstance(schema["metric_value"].dataType, DoubleType)
        assert isinstance(schema["dimensions"].dataType, MapType)
        assert isinstance(schema["window_start"].dataType, TimestampType)
