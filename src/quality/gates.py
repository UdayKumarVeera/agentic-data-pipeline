"""
Data quality gate engine.

Each gate is a declarative rule evaluated against a Spark DataFrame.
On failure: quarantine bad rows OR raise a hard stop depending on config.
"""
import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

logger = logging.getLogger(__name__)


@dataclass
class GateResult:
    gate_name: str
    passed: bool
    metric: Any
    threshold: Any
    message: str
    bad_row_count: int = 0
    bad_rows_sample: list = field(default_factory=list)


class QualityGateEngine:
    """
    Runs a suite of declarative quality gates against a DataFrame.

    Design: Gates are data-driven (config YAML → Python dict).
    Each gate returns a GateResult. The caller decides what to do with failures.
    """

    def __init__(self, config: dict):
        self.gates_config = config.get("gates", [])
        self.on_failure = config.get("on_failure", "quarantine")
        self.quarantine_path = config.get("quarantine_path", "./data/quarantine/")

    def run_all(self, df: DataFrame) -> tuple[DataFrame, list[GateResult]]:
        """
        Run all configured gates.
        Returns (clean_df, [GateResult, ...]).
        If on_failure='quarantine', bad rows are written to quarantine path and removed.
        If on_failure='fail', raises ValueError on first failure.
        """
        results = []
        clean_df = df
        bad_df = None

        for gate_cfg in self.gates_config:
            name = gate_cfg["name"]
            result, flagged = self._run_gate(clean_df, gate_cfg)
            results.append(result)

            if not result.passed:
                logger.warning(f"GATE FAILED: {name} — {result.message}")

                if self.on_failure == "fail":
                    raise ValueError(f"Quality gate '{name}' failed: {result.message}")

                elif self.on_failure == "quarantine" and flagged is not None:
                    bad_df = flagged if bad_df is None else bad_df.union(flagged)
                    # Remove flagged rows from clean set using anti-join on row_id
                    clean_df = clean_df.join(
                        flagged.select("_row_id"), on="_row_id", how="left_anti"
                    )
            else:
                logger.info(f"GATE PASSED: {name} — {result.message}")

        # Remove helper column
        if "_row_id" in clean_df.columns:
            clean_df = clean_df.drop("_row_id")

        # Write quarantined rows
        if bad_df is not None:
            quarantine_out = f"{self.quarantine_path}/{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}"
            bad_df.drop("_row_id").write.mode("append").parquet(quarantine_out)
            logger.info(f"Quarantined bad rows to {quarantine_out}")

        return clean_df, results

    def _run_gate(self, df: DataFrame, cfg: dict) -> tuple[GateResult, DataFrame | None]:
        name = cfg["name"]
        # Add row identifier for quarantine joins
        df = df.withColumn("_row_id", F.monotonically_increasing_id())

        if name == "null_check":
            return self._null_check(df, cfg)
        elif name == "amount_range":
            return self._range_check(df, cfg)
        elif name == "duplicate_check":
            return self._duplicate_check(df, cfg)
        elif name == "timestamp_freshness":
            return self._freshness_check(df, cfg)
        elif name == "row_count_threshold":
            return self._row_count_check(df, cfg)
        else:
            logger.warning(f"Unknown gate: {name}, skipping")
            return GateResult(name, True, None, None, "Skipped (unknown gate)"), None

    def _null_check(self, df: DataFrame, cfg: dict) -> tuple[GateResult, DataFrame | None]:
        columns = cfg.get("columns", [])
        max_null_pct = cfg.get("max_null_pct", 0.0)
        total = df.count()
        if total == 0:
            return GateResult("null_check", True, 0, max_null_pct, "Empty dataset"), None

        # Build condition: any of the key columns is null
        null_cond = F.lit(False)
        for col in columns:
            if col in df.columns:
                null_cond = null_cond | F.col(col).isNull()

        bad_rows = df.filter(null_cond)
        bad_count = bad_rows.count()
        actual_pct = bad_count / total

        passed = actual_pct <= max_null_pct
        return GateResult(
            "null_check", passed,
            round(actual_pct, 4), max_null_pct,
            f"Null rate {actual_pct:.2%} on {columns} (max={max_null_pct:.2%}). {bad_count} bad rows.",
            bad_count,
        ), bad_rows if not passed else None

    def _range_check(self, df: DataFrame, cfg: dict) -> tuple[GateResult, DataFrame | None]:
        col = cfg["column"]
        min_val, max_val = cfg.get("min"), cfg.get("max")
        if col not in df.columns:
            return GateResult("amount_range", True, None, None, f"Column {col} not present, skipped"), None

        cond = F.lit(False)
        if min_val is not None:
            cond = cond | (F.col(col) < min_val)
        if max_val is not None:
            cond = cond | (F.col(col) > max_val)

        bad_rows = df.filter(cond)
        bad_count = bad_rows.count()
        passed = bad_count == 0
        return GateResult(
            "amount_range", passed, bad_count, 0,
            f"{bad_count} rows out of range [{min_val}, {max_val}] on column '{col}'",
            bad_count,
        ), bad_rows if not passed else None

    def _duplicate_check(self, df: DataFrame, cfg: dict) -> tuple[GateResult, DataFrame | None]:
        keys = cfg.get("key_columns", [])
        max_dup_pct = cfg.get("max_duplicate_pct", 0.0)
        total = df.count()
        if total == 0:
            return GateResult("duplicate_check", True, 0, max_dup_pct, "Empty dataset"), None

        distinct = df.dropDuplicates(keys).count()
        dup_count = total - distinct
        dup_pct = dup_count / total
        passed = dup_pct <= max_dup_pct

        # Mark duplicate rows for quarantine
        window = F.row_number().over(
            __import__("pyspark.sql.window", fromlist=["Window"])
            .Window.partitionBy(keys).orderBy(F.lit(1))
        )
        dups = df.withColumn("_rn", window).filter(F.col("_rn") > 1).drop("_rn")

        return GateResult(
            "duplicate_check", passed,
            round(dup_pct, 4), max_dup_pct,
            f"{dup_count} duplicates ({dup_pct:.2%}) on keys {keys}",
            dup_count,
        ), dups if not passed else None

    def _freshness_check(self, df: DataFrame, cfg: dict) -> tuple[GateResult, DataFrame | None]:
        col = cfg["column"]
        max_age_hours = cfg.get("max_age_hours", 48)
        if col not in df.columns:
            return GateResult("timestamp_freshness", True, None, None, "Column not found, skipped"), None

        cutoff = datetime.utcnow() - timedelta(hours=max_age_hours)
        bad_rows = df.filter(F.col(col) < F.lit(cutoff))
        bad_count = bad_rows.count()
        passed = bad_count == 0
        return GateResult(
            "timestamp_freshness", passed, bad_count, 0,
            f"{bad_count} rows older than {max_age_hours}h cutoff ({cutoff})",
            bad_count,
        ), bad_rows if not passed else None

    def _row_count_check(self, df: DataFrame, cfg: dict) -> tuple[GateResult, DataFrame | None]:
        count = df.count()
        min_r = cfg.get("min_rows", 1)
        max_r = cfg.get("max_rows", 10_000_000)
        passed = min_r <= count <= max_r
        return GateResult(
            "row_count_threshold", passed,
            count, f"[{min_r}, {max_r}]",
            f"Row count {count} {'within' if passed else 'outside'} bounds [{min_r}, {max_r}]",
        ), None
