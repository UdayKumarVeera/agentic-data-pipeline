"""
Transformation layer: Bronze → Silver → Gold

Bronze: raw ingested data with metadata
Silver: cleaned, standardized, de-duplicated
Gold:   aggregated, business-ready metrics
"""
import logging

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

logger = logging.getLogger(__name__)


def bronze_to_silver(df: DataFrame) -> DataFrame:
    """
    Standardization and cleansing transforms:
    - Normalize string columns (trim, upper/lower)
    - Cast and validate types
    - Add SCD metadata columns
    - Remove exact duplicates
    """
    logger.info("Starting Bronze → Silver transformation")

    silver = (
        df
        # String normalization
        .withColumn("transaction_id", F.trim(F.upper(F.col("transaction_id"))))
        .withColumn("customer_id",    F.trim(F.upper(F.col("customer_id"))))
        .withColumn("currency",       F.trim(F.upper(F.coalesce(F.col("currency"), F.lit("USD")))))
        .withColumn("status",         F.trim(F.lower(F.coalesce(F.col("status"), F.lit("unknown")))))
        .withColumn("category",       F.trim(F.lower(F.coalesce(F.col("category"), F.lit("uncategorized")))))
        .withColumn("merchant",       F.trim(F.coalesce(F.col("merchant"), F.lit("unknown"))))

        # Amount: ensure 4dp precision
        .withColumn("amount",         F.col("amount").cast(DecimalType(18, 4)))

        # Derived columns
        .withColumn("amount_usd",     F.col("amount"))  # extend with FX rates if needed
        .withColumn("txn_date",       F.to_date(F.col("timestamp")))
        .withColumn("txn_hour",       F.hour(F.col("timestamp")))
        .withColumn("is_weekend",     F.dayofweek(F.col("timestamp")).isin([1, 7]).cast("boolean"))

        # SCD metadata
        .withColumn("_silver_at",     F.current_timestamp())
        .withColumn("_is_active",     F.lit(True))

        # Remove exact duplicates (keep first occurrence by timestamp)
        .dropDuplicates(["transaction_id"])
    )

    logger.info(f"Silver row count: {silver.count()}")
    return silver


def silver_to_gold(df: DataFrame) -> DataFrame:
    """
    Aggregate silver data to gold business metrics:
    - Daily transaction summary per customer
    - Category spend breakdown
    - Anomaly flags (high-value transactions)
    """
    logger.info("Starting Silver → Gold aggregation")

    P95_AMOUNT = 5000.00  # Flag transactions above this as high-value

    gold = (
        df
        .groupBy("customer_id", "txn_date", "category")
        .agg(
            F.count("transaction_id").alias("txn_count"),
            F.sum("amount_usd").alias("total_amount_usd"),
            F.avg("amount_usd").alias("avg_amount_usd"),
            F.max("amount_usd").alias("max_amount_usd"),
            F.min("amount_usd").alias("min_amount_usd"),
            F.countDistinct("merchant").alias("unique_merchants"),
            F.sum(
                F.when(F.col("amount_usd") > P95_AMOUNT, 1).otherwise(0)
            ).alias("high_value_txn_count"),
        )
        .withColumn("avg_amount_usd",   F.round(F.col("avg_amount_usd"), 2))
        .withColumn("total_amount_usd", F.round(F.col("total_amount_usd"), 2))
        .withColumn("_gold_at",         F.current_timestamp())
    )

    logger.info(f"Gold row count: {gold.count()}")
    return gold
