"""
Spark session factory with Delta Lake extensions.
Supports local, YARN, and Databricks runtimes.
"""
import logging
import os
from functools import lru_cache
from typing import Optional

import yaml
from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)

CONFIG_PATH = os.path.join(os.path.dirname(__file__), "../../config/pipeline_config.yaml")


def load_config(path: str = CONFIG_PATH) -> dict:
    with open(path) as f:
        return yaml.safe_load(f)


@lru_cache(maxsize=1)
def get_spark(config_path: str = CONFIG_PATH) -> SparkSession:
    """
    Build or retrieve the Spark session singleton.

    Delta Lake extensions are registered via spark.sql.extensions so that
    MERGE INTO, OPTIMIZE, and VACUUM commands work natively.
    """
    cfg = load_config(config_path)
    spark_cfg = cfg.get("spark", {})

    builder = (
        SparkSession.builder
        .appName(spark_cfg.get("app_name", "AgenticDataPipeline"))
        .master(spark_cfg.get("master", "local[*]"))
    )

    for key, val in spark_cfg.get("config", {}).items():
        builder = builder.config(key, str(val))

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    logger.info(f"Spark session created: {spark.version}")
    return spark
