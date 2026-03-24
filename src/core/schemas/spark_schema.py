"""
SparkSchema: A base dataclass with optional PySpark integration.
================================================================
Works as a plain dataclass anywhere. Spark features activate only
when you call them — imports are deferred so no PySpark dependency
is required at import time.
"""

import types
from dataclasses import asdict, dataclass, fields
from datetime import date, datetime
from typing import Union, get_args, get_origin, get_type_hints

_UNION_TYPES = (Union, types.UnionType)


@dataclass
class SparkSchema:
    """
    Base dataclass with lazy PySpark schema conversion.

    In a Spark environment:
        schema = Transaction.spark_schema()
        df = Transaction.create_df(spark, rows)
        df = Transaction.read_parquet(spark, path)

    Outside Spark (FastAPI, tests, scripts, etc.):
        t = Transaction("tx_001", "u_100", 49.99, ...)
        d = t.to_dict()
        j = t.to_json()
    """

    # ── Pure Python helpers (no Spark needed) ──────────────

    def to_dict(self) -> dict:
        """Convert to a plain dictionary."""
        return asdict(self)

    def to_json(self) -> str:
        """Serialize to JSON string."""
        import json

        def default(obj):
            if isinstance(obj, (datetime, date)):
                return obj.isoformat()
            raise TypeError(f"Not serializable: {type(obj)}")

        return json.dumps(self.to_dict(), default=default)

    @classmethod
    def from_dict(cls, data: dict):
        """Construct an instance from a dictionary."""
        return cls(**{f.name: data[f.name] for f in fields(cls) if f.name in data})

    @classmethod
    def field_names(cls) -> list[str]:
        """Return the list of field names."""
        return [f.name for f in fields(cls) if not f.name.startswith("_")]

    # ── Spark integration (lazy imports) ───────────────────

    @classmethod
    def _get_type_map(cls):
        """Build the Python → Spark type map on first use."""
        from pyspark.sql.types import (
            BooleanType,
            DateType,
            DoubleType,
            LongType,
            StringType,
            TimestampType,
        )

        return {
            str: StringType(),
            int: LongType(),
            float: DoubleType(),
            bool: BooleanType(),
            datetime: TimestampType(),
            date: DateType(),
        }

    @classmethod
    def _resolve_spark_type(cls, python_type):
        """Recursively resolve a Python type hint to a Spark DataType."""
        from pyspark.sql.types import ArrayType, MapType

        origin = get_origin(python_type)
        args = get_args(python_type)

        # Optional[X] → unwrap (Union[X, None])
        if origin in _UNION_TYPES:
            non_none = [a for a in args if a is not type(None)]
            if len(non_none) == 1:
                return cls._resolve_spark_type(non_none[0])

        # List[X] → ArrayType
        if origin is list:
            return ArrayType(cls._resolve_spark_type(args[0]))

        # Dict[K, V] → MapType
        if origin is dict:
            return MapType(
                cls._resolve_spark_type(args[0]),
                cls._resolve_spark_type(args[1]),
            )

        # Base types
        type_map = cls._get_type_map()
        spark_type = type_map.get(python_type)
        if spark_type is None:
            raise TypeError(
                f"No Spark type mapping for: {python_type}. "
                f"Extend _get_type_map() in your subclass to add it."
            )
        return spark_type

    @classmethod
    def _is_optional(cls, python_type) -> bool:
        origin = get_origin(python_type)
        args = get_args(python_type)
        if origin in _UNION_TYPES:
            return type(None) in args
        return False

    @classmethod
    def spark_schema(cls):
        """Convert this dataclass to a PySpark StructType. Requires PySpark."""
        from pyspark.sql.types import StructField, StructType

        hints = get_type_hints(cls)
        struct_fields = []
        for f in fields(cls):
            if f.name.startswith("_"):
                continue
            hint = hints[f.name]
            spark_type = cls._resolve_spark_type(hint)
            nullable = cls._is_optional(hint)
            struct_fields.append(StructField(f.name, spark_type, nullable=nullable))
        return StructType(struct_fields)

    @classmethod
    def create_df(cls, spark, rows: list):
        """Create a DataFrame from dataclass instances."""
        from pyspark.sql import Row

        spark_rows = [Row(**asdict(r)) for r in rows]
        return spark.createDataFrame(spark_rows, schema=cls.spark_schema())

    @classmethod
    def read_parquet(cls, spark, path: str, **options):
        """Read parquet with schema enforcement."""
        reader = spark.read.schema(cls.spark_schema())
        for k, v in options.items():
            reader = reader.option(k, v)
        return reader.parquet(path)

    @classmethod
    def read_csv(cls, spark, path: str, **options):
        """Read CSV with schema enforcement."""
        defaults = {"header": "true", "mode": "FAILFAST"}
        defaults.update(options)
        reader = spark.read.schema(cls.spark_schema())
        for k, v in defaults.items():
            reader = reader.option(k, v)
        return reader.csv(path)


# ─────────────────────────────────────────────────────────────
# Domain models — these work ANYWHERE
# ─────────────────────────────────────────────────────────────


@dataclass
class Transaction(SparkSchema):
    transaction_id: str
    user_id: str
    amount: float
    merchant: str | None = None
    is_fraud: bool = False
    timestamp: datetime = datetime.now()
    tags: list[str] = None

    def __post_init__(self):
        if self.tags is None:
            self.tags = []


@dataclass
class FraudAlert(SparkSchema):
    alert_id: str
    transaction_id: str
    user_id: str
    risk_score: float
    alert_timestamp: datetime
    reasons: list[str]
    is_confirmed: bool | None = None


# ─────────────────────────────────────────────────────────────
# Example: using the models outside Spark
# ─────────────────────────────────────────────────────────────

if __name__ == "__main__":
    # ── Works without PySpark installed ──

    # Construct
    tx = Transaction(
        transaction_id="tx_001",
        user_id="u_100",
        amount=49.99,
        merchant="Amazon",
        is_fraud=False,
        timestamp=datetime(2025, 6, 15, 10, 30),
        tags=["online", "retail"],
    )

    # Serialize
    print("Dict:", tx.to_dict())
    print("JSON:", tx.to_json())
    print("Fields:", Transaction.field_names())

    # Reconstruct from dict (e.g., from an API request body)
    raw = {
        "transaction_id": "tx_002",
        "user_id": "u_101",
        "amount": 5000.00,
        "is_fraud": True,
        "timestamp": datetime(2025, 6, 16, 3, 15),
        "tags": ["high_value"],
    }
    tx2 = Transaction.from_dict(raw)
    print("From dict:", tx2)
