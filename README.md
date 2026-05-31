# agentic-data-pipeline

Production-grade agentic data pipeline using **PySpark + Apache Airflow + Delta Lake**. Implements a full medallion architecture (Bronze → Silver → Gold) with declarative quality gates, SLA alerting, and automated rollback via Delta's ACID transactions.

## Architecture

```
                        ┌─────────────────────────────────────────────┐
                        │           Apache Airflow DAG                │
                        │                                             │
  Raw Source            │  [ingest] ──► [quality_gates] ──► [silver] │
  CSV/Parquet/JSON ────►│                    │                   │    │
                        │               quarantine           [gold]  │
                        │               /data/quarantine/      │     │
                        │                                  [optimize]│
                        │                                      │     │
                        │                               [alert_success]
                        └──────────────────────────────────────┘
                                           │
                        ┌──────────────────▼──────────────────┐
                        │         Delta Lake (Medallion)      │
                        │                                     │
                        │  Bronze: raw_transactions           │
                        │    └─► Silver: transactions_cleaned │
                        │           └─► Gold: aggregated      │
                        └─────────────────────────────────────┘
```

### Medallion Layers

| Layer | What | How |
|---|---|---|
| **Bronze** | Raw ingested data + metadata | Append-only |
| **Silver** | Cleaned, de-duped, standardized | MERGE INTO (upsert) |
| **Gold** | Business aggregates (daily customer spend) | Overwrite with partition |

### Key Design Decisions

| Decision | Choice | Reason |
|---|---|---|
| Write strategy | MERGE INTO (upsert) | Idempotent — safe for retries and re-runs |
| Quality gates | Declarative YAML config | Easy to add/modify without code changes |
| Failure handling | Quarantine pattern | Bad rows isolated, pipeline continues |
| Optimization | OPTIMIZE + Z-ORDER | Co-locates related data for query skipping |
| Orchestration | Airflow XCom | Passes row counts and run IDs between tasks |
| SLA alerting | Multi-channel (log/email/slack) | Observable from day one |

## Quickstart

```bash
git clone https://github.com/UdayKumarVeera/agentic-data-pipeline
cd agentic-data-pipeline
pip install -r requirements.txt

# Run tests
pytest tests/ -v

# Start Airflow
airflow db init
airflow webserver --port 8080 &
airflow scheduler &
# Copy dags/ to your AIRFLOW_HOME/dags/
```

## Quality Gates

Configured in `config/pipeline_config.yaml`:

```yaml
quality:
  gates:
    - name: null_check
      columns: [transaction_id, amount, timestamp, customer_id]
      max_null_pct: 0.0
    - name: amount_range
      column: amount
      min: 0.01
      max: 1000000.00
    - name: duplicate_check
      key_columns: [transaction_id]
      max_duplicate_pct: 0.0
    - name: timestamp_freshness
      column: timestamp
      max_age_hours: 48
  on_failure: quarantine
```

## Project Structure

```
agentic-data-pipeline/
├── dags/
│   └── pipeline_dag.py       # Airflow DAG: ingest→quality→silver→gold→optimize
├── src/
│   ├── spark_session.py      # Spark session factory (Delta extensions)
│   ├── ingestion/reader.py   # CSV/Parquet/Delta/JSON readers
│   ├── quality/gates.py      # Declarative quality gate engine
│   ├── transform/            # Bronze→Silver→Gold transformations
│   ├── delta/writer.py       # MERGE, OPTIMIZE, VACUUM
│   └── alerts/alerting.py    # Email + Slack + log alerting
├── config/
│   └── pipeline_config.yaml  # Single source of truth for all config
├── tests/
│   └── test_pipeline.py
└── requirements.txt
```
