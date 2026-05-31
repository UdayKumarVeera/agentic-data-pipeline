"""
Ingestion layer: reads raw source data into a Spark DataFrame.
Supports CSV, Parquet, JSON, and Delta sources.
"""
import logging
from datetime import datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DecimalType, StringType, StructField, StructType, TimestampType,
)

logger = logging.getLogger(__name__)

# ── Canonical transaction schema ───────────────────────────────────────────────
TRANSACTION_SCHEMA = StructType([
    StructField("transaction_id",  StringType(),   nullable=False),
    StructField("customer_id",     StringType(),   nullable=False),
    StructField("amount",          DecimalType(18, 4), nullable=False),
    StructField("currency",        StringType(),   nullable=True),
    StructField("timestamp",       TimestampType(), nullable=False),
    StructField("merchant",        StringType(),   nullable=True),
    StructField("category",        StringType(),   nullable=True),
    StructField("status",          StringType(),   nullable=True),
    StructField("source_system",   StringType(),   nullable=True),
])


def read_csv(spark: SparkSession, path: str, enforce_schema: bool = True) -> DataFrame:
    """Read CSV with optional schema enforcement."""
    reader = spark.read.option("header", "true").option("inferSchema", not enforce_schema)
    if enforce_schema:
        reader = reader.schema(TRANSACTION_SCHEMA)
    df = reader.csv(path)
    logger.info(f"Ingested CSV from {path}: {df.count()} rows")
    return df


def read_parquet(spark: SparkSession, path: str) -> DataFrame:
    df = spark.read.parquet(path)
    logger.info(f"Ingested Parquet from {path}: {df.count()} rows")
    return df


def read_delta(spark: SparkSession, path: str) -> DataFrame:
    df = spark.read.format("delta").load(path)
    logger.info(f"Ingested Delta from {path}: {df.count()} rows")
    return df


def read_source(spark: SparkSession, source_type: str, path: str,
                schema_enforcement: bool = True) -> DataFrame:
    """
    Unified entry point. Adds ingestion metadata columns:
      - _ingested_at  : processing timestamp
      - _source_path  : origin path for lineage
    """
    readers = {
        "csv":     lambda: read_csv(spark, path, schema_enforcement),
        "parquet": lambda: read_parquet(spark, path),
        "delta":   lambda: read_delta(spark, path),
        "json":    lambda: spark.read.json(path),
    }

    if source_type not in readers:
        raise ValueError(f"Unsupported source type: {source_type}. Choose from {list(readers)}")

    df = readers[source_type]()

    return df.withColumn("_ingested_at", F.lit(datetime.utcnow().isoformat())) \
             .withColumn("_source_path",  F.lit(path))
