"""
Automated Data Quality Validation Gates with Single-Pass Quarantine Routing
and Configurable Null/Malformed Threshold Enforcement.
"""
from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


class DataQualityThresholdError(ValueError):
    """Raised when a tenant batch exceeds its configured DQ failure rate threshold."""


@dataclass(frozen=True)
class DQGateMetrics:
    total_records: int
    valid_records: int
    quarantined_records: int
    failure_rate: float
    null_threshold_pct: float | None
    passed_gate: bool


def _non_empty_expr(col_name: str) -> Column:
    col = F.col(col_name)
    return col.isNotNull() & (F.length(F.trim(col.cast("string"))) > 0)


def evaluate_dq_gate(
    df: DataFrame,
    primary_key: str,
    required_cols: list[str],
    null_threshold_pct: float | None = None,
) -> tuple[DataFrame, DataFrame, DQGateMetrics]:
    """
    Validate schema/null constraints in a single Spark aggregation scan:
      - `primary_key` non-null and non-whitespace
      - all `required_cols` non-null and non-whitespace
      - `total_claim_cost` (if present) casts cleanly to a finite non-negative double
    Returns `(valid_df, quarantine_df, DQGateMetrics)`.
    """
    condition = _non_empty_expr(primary_key)
    reasons: list[Column] = [
        F.when(~_non_empty_expr(primary_key), F.lit(f"missing_{primary_key}"))
    ]

    for col_name in required_cols:
        col_ok = _non_empty_expr(col_name)
        condition = condition & col_ok
        reasons.append(F.when(~col_ok, F.lit(f"missing_{col_name}")))

    if "total_claim_cost" in df.columns:
        cost_double = F.col("total_claim_cost").cast("double")
        cost_ok = (
            F.col("total_claim_cost").isNotNull()
            & cost_double.isNotNull()
            & (~F.isnan(cost_double))
            & (cost_double >= 0.0)
        )
        condition = condition & cost_ok
        reasons.append(F.when(~cost_ok, F.lit("invalid_total_claim_cost")))

    # Single-pass metrics scan avoiding redundant df.count() + quarantine_df.count()
    counts_row = df.select(
        F.count(F.lit(1)).alias("total"),
        F.coalesce(F.sum(F.when(~condition, F.lit(1)).otherwise(F.lit(0))), F.lit(0)).alias("quarantined"),
    ).first()

    total = int(counts_row["total"]) if counts_row is not None else 0
    quarantined = int(counts_row["quarantined"]) if counts_row is not None else 0
    valid = total - quarantined
    failure_rate = (quarantined / total) if total > 0 else 0.0
    passed_gate = True if null_threshold_pct is None else (failure_rate <= null_threshold_pct)

    valid_df = df.filter(condition)
    quarantine_df = df.filter(~condition).withColumn(
        "quarantine_reason",
        F.concat_ws("|", *reasons),
    )

    metrics = DQGateMetrics(
        total_records=total,
        valid_records=valid,
        quarantined_records=quarantined,
        failure_rate=failure_rate,
        null_threshold_pct=null_threshold_pct,
        passed_gate=passed_gate,
    )
    return valid_df, quarantine_df, metrics


def validate_and_route_quarantine(
    df: DataFrame,
    primary_key: str,
    required_cols: list[str],
    null_threshold_pct: float | None = None,
    enforce_threshold: bool = False,
) -> tuple[DataFrame, DataFrame, float]:
    """
    Validates data quality constraints and splits into `(valid_df, quarantine_df, failure_rate)`.
    When `null_threshold_pct` is set and `enforce_threshold=True`, raises
    `DataQualityThresholdError` if `failure_rate > null_threshold_pct`.
    """
    valid_df, quarantine_df, metrics = evaluate_dq_gate(
        df=df,
        primary_key=primary_key,
        required_cols=required_cols,
        null_threshold_pct=null_threshold_pct,
    )
    if enforce_threshold and null_threshold_pct is not None and not metrics.passed_gate:
        raise DataQualityThresholdError(
            f"Data quality gate breached: failure_rate={metrics.failure_rate:.4f} "
            f"exceeds null_threshold_pct={null_threshold_pct:.4f} "
            f"({metrics.quarantined_records}/{metrics.total_records} rows malformed)."
        )
    return valid_df, quarantine_df, metrics.failure_rate
