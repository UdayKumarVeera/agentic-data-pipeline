"""
Delta Lake writer.
Supports: overwrite, append, upsert (MERGE INTO), optimize + vacuum.
"""
import logging

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession

logger = logging.getLogger(__name__)


def write_delta(
    df: DataFrame,
    path: str,
    mode: str = "overwrite",
    partition_cols: list[str] = None,
) -> None:
    """Simple write — used for first load or full refresh."""
    writer = df.write.format("delta").mode(mode)
    if partition_cols:
        writer = writer.partitionBy(*partition_cols)
    writer.save(path)
    logger.info(f"Wrote {df.count()} rows to Delta at {path} (mode={mode})")


def upsert_delta(
    spark: SparkSession,
    source_df: DataFrame,
    target_path: str,
    merge_key: str,
    partition_cols: list[str] = None,
) -> dict:
    """
    MERGE INTO (upsert) — idempotent write pattern for incremental loads.

    Behaviour:
    - MATCHED: update all columns
    - NOT MATCHED: insert new row

    Returns metrics dict with inserted/updated counts.

    Design note: MERGE is chosen over overwrite for incremental pipelines
    because it preserves history in the Delta log and enables time-travel.
    """
    if not DeltaTable.isDeltaTable(spark, target_path):
        logger.info(f"Target {target_path} doesn't exist — doing initial write")
        write_delta(source_df, target_path, mode="overwrite", partition_cols=partition_cols)
        return {"action": "initial_write", "rows": source_df.count()}

    target = DeltaTable.forPath(spark, target_path)

    target.alias("target").merge(
        source_df.alias("source"),
        f"target.{merge_key} = source.{merge_key}"
    ).whenMatchedUpdateAll() \
     .whenNotMatchedInsertAll() \
     .execute()

    # Read back the operation metrics from Delta log
    history = target.history(1).select("operationMetrics").collect()
    metrics = history[0][0] if history else {}
    logger.info(f"MERGE complete at {target_path}: {metrics}")
    return metrics


def optimize_table(spark: SparkSession, path: str, z_order_cols: list[str] = None) -> None:
    """
    Run OPTIMIZE to compact small files + optional Z-ORDER for query acceleration.

    Z-ORDER on frequently filtered columns (e.g., customer_id, txn_date)
    co-locates related data, enabling data-skipping in Databricks/Delta.
    """
    z_clause = f"ZORDER BY ({', '.join(z_order_cols)})" if z_order_cols else ""
    spark.sql(f"OPTIMIZE delta.`{path}` {z_clause}")
    logger.info(f"OPTIMIZE complete on {path}" + (f" ZORDER BY {z_order_cols}" if z_order_cols else ""))


def vacuum_table(spark: SparkSession, path: str, retain_hours: int = 168) -> None:
    """Remove files older than retain_hours (default 7 days)."""
    spark.sql(f"VACUUM delta.`{path}` RETAIN {retain_hours} HOURS")
    logger.info(f"VACUUM complete on {path} (retained {retain_hours}h)")
