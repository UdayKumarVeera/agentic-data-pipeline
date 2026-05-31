"""
Tests for quality gate engine.
Uses a local Spark session (no Delta required for unit tests).
Run: pytest tests/ -v
"""
import pytest
from unittest.mock import patch, MagicMock
from datetime import datetime, timedelta


@pytest.fixture(scope="session")
def spark():
    """Local Spark session for testing."""
    from pyspark.sql import SparkSession
    return (
        SparkSession.builder
        .master("local[2]")
        .appName("test-quality-gates")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )


@pytest.fixture
def sample_df(spark):
    from pyspark.sql.types import StructType, StructField, StringType, DecimalType, TimestampType
    schema = StructType([
        StructField("transaction_id", StringType()),
        StructField("customer_id",    StringType()),
        StructField("amount",         DecimalType(18, 4)),
        StructField("timestamp",      TimestampType()),
    ])
    data = [
        ("TXN001", "CUST001", 100.0, datetime.utcnow()),
        ("TXN002", "CUST002", 250.5, datetime.utcnow()),
        ("TXN003", "CUST003", 50.0,  datetime.utcnow()),
    ]
    return spark.createDataFrame(data, schema)


def test_null_check_passes_clean_data(spark, sample_df):
    from src.quality.gates import QualityGateEngine
    engine = QualityGateEngine({
        "gates": [{"name": "null_check", "columns": ["transaction_id", "amount"], "max_null_pct": 0.0}],
        "on_failure": "quarantine",
        "quarantine_path": "/tmp/quarantine_test"
    })
    clean_df, results = engine.run_all(sample_df)
    assert results[0].passed is True
    assert clean_df.count() == 3


def test_null_check_fails_on_nulls(spark):
    from pyspark.sql import Row
    from src.quality.gates import QualityGateEngine

    df = spark.createDataFrame([
        Row(transaction_id="T1", customer_id="C1", amount=100.0),
        Row(transaction_id=None, customer_id="C2", amount=200.0),  # Null!
    ])
    engine = QualityGateEngine({
        "gates": [{"name": "null_check", "columns": ["transaction_id"], "max_null_pct": 0.0}],
        "on_failure": "quarantine",
        "quarantine_path": "/tmp/quarantine_test"
    })
    clean_df, results = engine.run_all(df)
    assert results[0].passed is False
    assert results[0].bad_row_count == 1
    assert clean_df.count() == 1  # Bad row quarantined


def test_range_check_passes(spark, sample_df):
    from src.quality.gates import QualityGateEngine
    engine = QualityGateEngine({
        "gates": [{"name": "amount_range", "column": "amount", "min": 0.01, "max": 1000000}],
        "on_failure": "warn",
    })
    _, results = engine.run_all(sample_df)
    assert results[0].passed is True


def test_duplicate_check_detects_dupes(spark):
    from pyspark.sql import Row
    from src.quality.gates import QualityGateEngine

    df = spark.createDataFrame([
        Row(transaction_id="T1", amount=100.0),
        Row(transaction_id="T1", amount=100.0),  # Duplicate!
        Row(transaction_id="T2", amount=200.0),
    ])
    engine = QualityGateEngine({
        "gates": [{"name": "duplicate_check", "key_columns": ["transaction_id"], "max_duplicate_pct": 0.0}],
        "on_failure": "warn",
    })
    _, results = engine.run_all(df)
    assert results[0].passed is False
    assert results[0].bad_row_count == 1


def test_row_count_gate(spark, sample_df):
    from src.quality.gates import QualityGateEngine
    engine = QualityGateEngine({
        "gates": [{"name": "row_count_threshold", "min_rows": 1, "max_rows": 100}],
        "on_failure": "fail",
    })
    _, results = engine.run_all(sample_df)
    assert results[0].passed is True
    assert results[0].metric == 3


def test_silver_transform_deduplicates(spark, sample_df):
    from src.transform.transformations import bronze_to_silver
    df_with_dups = sample_df.union(sample_df)
    assert df_with_dups.count() == 6
    silver = bronze_to_silver(df_with_dups)
    assert silver.count() == 3  # Deduped
    assert "txn_date" in silver.columns
    assert "_silver_at" in silver.columns
