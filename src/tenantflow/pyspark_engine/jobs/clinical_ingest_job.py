"""
PySpark Clinical Encounter Ingestion Job for Multi-Tenant Healthcare Lakehouse.
Enforces:
  1. Single-pass Data Quality gate + quarantine routing (`null_threshold_pct`)
  2. HIPAA Safe Harbor bounded date jittering (`jitter_dates`)
  3. Per-tenant HMAC-SHA256 PHI identifier masking (`mask_patient_identifiers`) with
     cleartext `patient_id` removal so raw PHI is never persisted
  4. Strongly typed schema (`total_claim_cost` -> double, `encounter_class`, `provider_id`)
"""
from __future__ import annotations

from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from tenantflow.pyspark_engine.dq_gates import DataQualityThresholdError, evaluate_dq_gate
from tenantflow.pyspark_engine.isolation import jitter_dates, mask_patient_identifiers


def run_ingest_job(
    spark: SparkSession,
    input_path: str,
    output_path: str,
    tenant_id: str,
    quarantine_path: str | None = None,
    null_threshold_pct: float = 0.05,
    date_jitter_days: int = 14,
    quarantine_enabled: bool = True,
) -> dict[str, Any]:
    """
    Execute the HIPAA-compliant clinical ingestion pipeline for `tenant_id`.
    Writes curated PHI-masked Parquet to `{output_path}/valid` (and quarantined rows to
    `quarantine_path` or `{output_path}/quarantine` when present).
    """
    df = spark.read.option("header", "true").csv(input_path)

    # Normalize expected analytical columns while preserving incoming schema
    if "encounter_class" not in df.columns:
        df = df.withColumn("encounter_class", F.lit("UNSPECIFIED"))
    else:
        df = df.withColumn(
            "encounter_class",
            F.coalesce(
                F.when(F.length(F.trim(F.col("encounter_class"))) > 0, F.trim(F.col("encounter_class"))),
                F.lit("UNSPECIFIED"),
            ),
        )

    if "provider_id" not in df.columns:
        df = df.withColumn("provider_id", F.lit("PROV-UNASSIGNED"))
    else:
        df = df.withColumn(
            "provider_id",
            F.coalesce(
                F.when(F.length(F.trim(F.col("provider_id"))) > 0, F.trim(F.col("provider_id"))),
                F.lit("PROV-UNASSIGNED"),
            ),
        )

    if "total_claim_cost" not in df.columns:
        df = df.withColumn("total_claim_cost", F.lit(0.0).cast("double"))

    valid_df, quaran_df, dq_metrics = evaluate_dq_gate(
        df=df,
        primary_key="encounter_id",
        required_cols=["patient_id", "start_time"],
        null_threshold_pct=null_threshold_pct,
    )

    effective_quarantine_dir = quarantine_path or f"{output_path}/quarantine"
    if quarantine_enabled and dq_metrics.quarantined_records > 0:
        safe_quaran_df = mask_patient_identifiers(
            quaran_df,
            id_col="patient_id",
            tenant_id=tenant_id,
            drop_source=True,
        )
        safe_quaran_df.write.mode("overwrite").parquet(effective_quarantine_dir)

    if not dq_metrics.passed_gate:
        raise DataQualityThresholdError(
            f"Tenant '{tenant_id}' DQ gate breached: failure_rate={dq_metrics.failure_rate:.4%} "
            f"exceeds null_threshold_pct={null_threshold_pct:.4%} "
            f"({dq_metrics.quarantined_records}/{dq_metrics.total_records} quarantined)."
        )

    # Cast numeric cost, jitter admission date using patient_id seed, then hash & drop raw patient_id!
    curated_df = (
        valid_df.withColumn("total_claim_cost", F.col("total_claim_cost").cast("double"))
        .withColumn("tenant_id", F.lit(tenant_id))
    )
    curated_df = jitter_dates(
        curated_df,
        date_col="start_time",
        max_jitter_days=date_jitter_days,
        id_col="patient_id",
    )
    # Drop raw admission timestamp & cleartext patient_id so zero raw PHI reaches curated Parquet
    curated_df = mask_patient_identifiers(
        curated_df,
        id_col="patient_id",
        tenant_id=tenant_id,
        drop_source=True,
    ).drop("start_time")

    valid_output_dir = f"{output_path}/valid"
    curated_df.write.mode("overwrite").parquet(valid_output_dir)

    return {
        "tenant_id": tenant_id,
        "total_records": dq_metrics.total_records,
        "valid_records": dq_metrics.valid_records,
        "quarantined_records": dq_metrics.quarantined_records,
        "failure_rate": round(dq_metrics.failure_rate, 6),
        "valid_output_path": valid_output_dir,
        "quarantine_output_path": effective_quarantine_dir if dq_metrics.quarantined_records > 0 else None,
    }
