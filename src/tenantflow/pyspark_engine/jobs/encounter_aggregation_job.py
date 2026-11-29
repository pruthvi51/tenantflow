"""
PySpark Clinical Encounter Analytical Aggregation Job.
Joins curated encounters with provider dimension tables via AQE + selective
salted skew-join (when provider directory is supplied) and materializes
encounter-class analytical marts.
"""
from __future__ import annotations

from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from tenantflow.pyspark_engine.skew_join import salted_skew_join


def run_aggregation_job(
    spark: SparkSession,
    input_path: str,
    output_path: str,
    providers_path: str | None = None,
    salt_buckets: int = 8,
    skew_threshold_ratio: float = 3.0,
) -> int:
    """
    Aggregate curated tenant encounters into analytical utilization & cost marts.
    Returns the number of materialized encounter_class mart rows.
    """
    df = spark.read.parquet(input_path)
    df = df.withColumn("total_claim_cost", F.col("total_claim_cost").cast("double"))

    if providers_path and Path(providers_path).exists() and "provider_id" in df.columns:
        p_path = Path(providers_path)
        if p_path.suffix.lower() == ".csv":
            providers_df = spark.read.option("header", "true").csv(providers_path)
        else:
            providers_df = spark.read.parquet(providers_path)

        df = salted_skew_join(
            spark=spark,
            fact_df=df,
            dim_df=providers_df,
            join_key="provider_id",
            salt_buckets=salt_buckets,
            skew_threshold_ratio=skew_threshold_ratio,
            how="left",
        )

    agg_exprs = [
        F.count("encounter_id").alias("total_visits"),
        F.round(F.avg("total_claim_cost"), 2).alias("avg_cost"),
        F.round(F.sum("total_claim_cost"), 2).alias("total_cost"),
    ]
    if "patient_id_masked" in df.columns:
        agg_exprs.append(F.countDistinct("patient_id_masked").alias("unique_patients"))
    if "provider_id" in df.columns:
        agg_exprs.append(F.countDistinct("provider_id").alias("active_providers"))

    agg_df = df.groupBy("encounter_class").agg(*agg_exprs).orderBy("encounter_class")
    # Collect small aggregated summary rows (<= ~10 encounter classes) and write Parquet without double scan
    agg_df.cache()
    mart_count = agg_df.count()
    agg_df.write.mode("overwrite").parquet(output_path)
    agg_df.unpersist()
    return mart_count
