"""Tests for SparkSchema base class."""

import json
from dataclasses import dataclass
from datetime import date, datetime

import pytest
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DateType,
    DoubleType,
    LongType,
    MapType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.core.schemas.spark_schema import SparkSchema

# ── Test fixtures ──────────────────────────────────────────


@dataclass
class SimpleModel(SparkSchema):
    name: str
    age: int
    score: float
    active: bool


@dataclass
class ModelWithOptionals(SparkSchema):
    id: str
    label: str | None = None
    count: int | None = None


@dataclass
class ModelWithCollections(SparkSchema):
    id: str
    tags: list[str] = None
    metadata: dict[str, int] = None

    def __post_init__(self):
        if self.tags is None:
            self.tags = []
        if self.metadata is None:
            self.metadata = {}


@dataclass
class ModelWithDates(SparkSchema):
    id: str
    created_at: datetime = None
    birth_date: date = None


# ── Pure Python tests (no Spark needed) ───────────────────


class TestToDict:
    def test_simple_model(self):
        m = SimpleModel(name="Alice", age=30, score=9.5, active=True)
        d = m.to_dict()
        assert d == {"name": "Alice", "age": 30, "score": 9.5, "active": True}

    def test_model_with_none(self):
        m = ModelWithOptionals(id="x")
        d = m.to_dict()
        assert d == {"id": "x", "label": None, "count": None}


class TestToJson:
    def test_simple_model(self):
        m = SimpleModel(name="Bob", age=25, score=8.0, active=False)
        j = json.loads(m.to_json())
        assert j["name"] == "Bob"
        assert j["age"] == 25

    def test_datetime_serialization(self):
        dt = datetime(2025, 6, 15, 10, 30)
        m = ModelWithDates(id="d1", created_at=dt)
        j = json.loads(m.to_json())
        assert j["created_at"] == "2025-06-15T10:30:00"

    def test_date_serialization(self):
        d = date(2025, 6, 15)
        m = ModelWithDates(id="d2", birth_date=d)
        j = json.loads(m.to_json())
        assert j["birth_date"] == "2025-06-15"


class TestFromDict:
    def test_round_trip(self):
        m = SimpleModel(name="Carol", age=40, score=7.5, active=True)
        m2 = SimpleModel.from_dict(m.to_dict())
        assert m == m2

    def test_ignores_extra_keys(self):
        data = {"name": "Dan", "age": 35, "score": 6.0, "active": True, "extra": "ignored"}
        m = SimpleModel.from_dict(data)
        assert m.name == "Dan"

    def test_missing_optional_keys(self):
        data = {"id": "x"}
        m = ModelWithOptionals.from_dict(data)
        assert m.label is None


class TestFieldNames:
    def test_returns_field_names(self):
        assert SimpleModel.field_names() == ["name", "age", "score", "active"]

    def test_excludes_private_fields(self):
        @dataclass
        class WithPrivate(SparkSchema):
            public: str
            _private: str = "hidden"

        assert WithPrivate.field_names() == ["public"]


# ── Spark integration tests ───────────────────────────────


@pytest.mark.integration
class TestSparkSchema:
    def test_simple_schema(self):
        schema = SimpleModel.spark_schema()
        expected = StructType(
            [
                StructField("name", StringType(), nullable=False),
                StructField("age", LongType(), nullable=False),
                StructField("score", DoubleType(), nullable=False),
                StructField("active", BooleanType(), nullable=False),
            ]
        )
        assert schema == expected

    def test_optional_fields_are_nullable(self):
        schema = ModelWithOptionals.spark_schema()
        label_field = schema["label"]
        assert label_field.nullable is True
        id_field = schema["id"]
        assert id_field.nullable is False

    def test_list_type(self):
        schema = ModelWithCollections.spark_schema()
        tags_field = schema["tags"]
        assert isinstance(tags_field.dataType, ArrayType)
        assert isinstance(tags_field.dataType.elementType, StringType)

    def test_dict_type(self):
        schema = ModelWithCollections.spark_schema()
        meta_field = schema["metadata"]
        assert isinstance(meta_field.dataType, MapType)
        assert isinstance(meta_field.dataType.keyType, StringType)
        assert isinstance(meta_field.dataType.valueType, LongType)

    def test_datetime_types(self):
        schema = ModelWithDates.spark_schema()
        assert isinstance(schema["created_at"].dataType, TimestampType)
        assert isinstance(schema["birth_date"].dataType, DateType)


@pytest.mark.integration
class TestCreateDataFrame:
    def test_create_df(self, spark):
        rows = [
            SimpleModel(name="Alice", age=30, score=9.5, active=True),
            SimpleModel(name="Bob", age=25, score=8.0, active=False),
        ]
        df = SimpleModel.create_df(spark, rows)
        assert df.count() == 2
        assert df.schema == SimpleModel.spark_schema()

    def test_create_df_with_optionals(self, spark):
        rows = [
            ModelWithOptionals(id="1", label="hello"),
            ModelWithOptionals(id="2"),
        ]
        df = ModelWithOptionals.create_df(spark, rows)
        assert df.count() == 2
        row = df.filter("id = '2'").first()
        assert row.label is None


class TestUnmappedType:
    def test_raises_for_unknown_type(self):
        @dataclass
        class BadModel(SparkSchema):
            data: bytes

        with pytest.raises(TypeError, match="No Spark type mapping for"):
            BadModel.spark_schema()
