"""
Airflow DAG: Agentic Data Pipeline
Orchestrates: ingest → quality_gates → silver → gold → delta_write → optimize

Schedule: 6AM UTC daily
Retries: 2 with 5-minute delay
"""
import time
import uuid
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

# ── Default Args ──────────────────────────────────────────────────────────────
default_args = {
    "owner": "uday.veera",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": True,
    "email_on_retry": False,
    "email": ["udveera.ca@gmail.com"],
}

# ── Task Functions ────────────────────────────────────────────────────────────

def task_ingest(**context):
    """Ingest raw source data and push row count to XCom."""
    import yaml
    from src.ingestion.reader import read_source
    from src.spark_session import get_spark

    with open("/opt/airflow/config/pipeline_config.yaml") as f:
        cfg = yaml.safe_load(f)

    spark = get_spark()
    source_cfg = cfg["source"]
    df = read_source(spark, source_cfg["type"], source_cfg["path"],
                     source_cfg.get("schema_enforcement", True))

    row_count = df.count()
    context["ti"].xcom_push(key="raw_row_count", value=row_count)
    context["ti"].xcom_push(key="run_id", value=str(uuid.uuid4())[:8])

    # Persist to bronze Delta (append preserves history)
    from src.delta.writer import write_delta
    write_delta(df, cfg["delta"]["base_path"] + cfg["delta"]["tables"]["raw"],
                mode="append", partition_cols=["_ingested_at"])

    print(f"[INGEST] Loaded {row_count} rows")
    return row_count


def task_quality_gates(**context):
    """Run all quality gates. Quarantine or fail on bad data."""
    import yaml
    from src.delta.writer import read_delta
    from src.quality.gates import QualityGateEngine
    from src.spark_session import get_spark

    with open("/opt/airflow/config/pipeline_config.yaml") as f:
        cfg = yaml.safe_load(f)

    spark = get_spark()
    raw_path = cfg["delta"]["base_path"] + cfg["delta"]["tables"]["raw"]
    df = spark.read.format("delta").load(raw_path)

    engine = QualityGateEngine(cfg["quality"])
    clean_df, results = engine.run_all(df)

    failed_gates = [r.gate_name for r in results if not r.passed]
    if failed_gates:
        print(f"[QUALITY] Gates failed: {failed_gates}")
    else:
        print(f"[QUALITY] All {len(results)} gates passed")

    context["ti"].xcom_push(key="quality_failures", value=failed_gates)
    context["ti"].xcom_push(key="clean_row_count", value=clean_df.count())

    # Persist clean data temporarily for next task
    clean_df.write.format("delta").mode("overwrite").save(
        cfg["delta"]["base_path"] + "staging_clean"
    )


def task_silver_transform(**context):
    """Transform clean data to Silver (standardized, de-duped)."""
    import yaml
    from src.delta.writer import upsert_delta
    from src.spark_session import get_spark
    from src.transform.transformations import bronze_to_silver

    with open("/opt/airflow/config/pipeline_config.yaml") as f:
        cfg = yaml.safe_load(f)

    spark = get_spark()
    clean_df = spark.read.format("delta").load(cfg["delta"]["base_path"] + "staging_clean")
    silver_df = bronze_to_silver(clean_df)

    silver_path = cfg["delta"]["base_path"] + cfg["delta"]["tables"]["silver"]
    metrics = upsert_delta(spark, silver_df, silver_path,
                           merge_key=cfg["delta"]["merge_key"],
                           partition_cols=["txn_date"])
    print(f"[SILVER] Upsert metrics: {metrics}")


def task_gold_aggregate(**context):
    """Aggregate Silver to Gold business metrics."""
    import yaml
    from src.delta.writer import write_delta
    from src.spark_session import get_spark
    from src.transform.transformations import silver_to_gold

    with open("/opt/airflow/config/pipeline_config.yaml") as f:
        cfg = yaml.safe_load(f)

    spark = get_spark()
    silver_path = cfg["delta"]["base_path"] + cfg["delta"]["tables"]["silver"]
    silver_df = spark.read.format("delta").load(silver_path)

    gold_df = silver_to_gold(silver_df)
    gold_path = cfg["delta"]["base_path"] + cfg["delta"]["tables"]["gold"]
    write_delta(gold_df, gold_path, mode="overwrite", partition_cols=["txn_date"])
    print(f"[GOLD] Wrote {gold_df.count()} aggregated rows")


def task_optimize(**context):
    """Run OPTIMIZE + VACUUM on Silver and Gold tables."""
    import yaml
    from src.delta.writer import optimize_table, vacuum_table
    from src.spark_session import get_spark

    with open("/opt/airflow/config/pipeline_config.yaml") as f:
        cfg = yaml.safe_load(f)

    spark = get_spark()
    base = cfg["delta"]["base_path"]
    retain_hours = cfg["delta"].get("vacuum_retain_hours", 168)

    for table_key, z_order in [
        ("silver", ["customer_id", "txn_date"]),
        ("gold",   ["customer_id", "txn_date"]),
    ]:
        path = base + cfg["delta"]["tables"][table_key]
        optimize_table(spark, path, z_order_cols=z_order)
        vacuum_table(spark, path, retain_hours=retain_hours)

    print("[OPTIMIZE] Complete")


def task_alert_success(**context):
    """Send success notification with run metrics."""
    import yaml
    from src.alerts.alerting import AlertManager, PipelineEvent

    with open("/opt/airflow/config/pipeline_config.yaml") as f:
        cfg = yaml.safe_load(f)

    ti = context["ti"]
    run_id = ti.xcom_pull(key="run_id", task_ids="ingest") or "unknown"
    rows = ti.xcom_pull(key="clean_row_count", task_ids="quality_gates") or 0
    quality_failures = ti.xcom_pull(key="quality_failures", task_ids="quality_gates") or []

    event = PipelineEvent(
        pipeline_name="agentic-data-pipeline",
        run_id=run_id,
        status="success",
        rows_processed=rows,
        quality_failures=quality_failures,
    )
    AlertManager(cfg["sla"]).send(event)


# ── DAG Definition ────────────────────────────────────────────────────────────
with DAG(
    dag_id="agentic_data_pipeline",
    description="Agentic PySpark + Delta Lake pipeline with quality gates",
    schedule_interval="0 6 * * *",
    start_date=days_ago(1),
    default_args=default_args,
    catchup=False,
    tags=["data-engineering", "delta-lake", "pyspark"],
) as dag:

    ingest          = PythonOperator(task_id="ingest",          python_callable=task_ingest)
    quality_gates   = PythonOperator(task_id="quality_gates",   python_callable=task_quality_gates)
    silver_transform = PythonOperator(task_id="silver_transform", python_callable=task_silver_transform)
    gold_aggregate  = PythonOperator(task_id="gold_aggregate",  python_callable=task_gold_aggregate)
    optimize        = PythonOperator(task_id="optimize",        python_callable=task_optimize)
    alert_success   = PythonOperator(task_id="alert_success",   python_callable=task_alert_success)

    # ── Task dependencies ─────────────────────────────────────────────────────
    ingest >> quality_gates >> silver_transform >> gold_aggregate >> optimize >> alert_success
