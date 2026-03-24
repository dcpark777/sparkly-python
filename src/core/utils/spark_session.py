"""Spark session factory with environment-aware configuration."""

from pyspark.sql import SparkSession


def get_spark_session(app_name: str, env: str = "dev") -> SparkSession:
    """Create or retrieve a SparkSession.

    On Databricks, this returns the existing session. Locally, it creates
    a new session with Delta Lake support for testing.
    """
    builder = SparkSession.builder.appName(f"sparkly-{app_name}-{env}")

    try:
        # On Databricks, a session already exists
        return SparkSession.getActiveSession() or builder.getOrCreate()
    except Exception:
        # Local development: configure Delta Lake
        return (
            builder.master("local[*]")
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.sql.shuffle.partitions", "4")
            .getOrCreate()
        )
