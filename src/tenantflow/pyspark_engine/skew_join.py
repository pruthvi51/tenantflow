"""
Adaptive Query Execution (AQE) + Selective Salted Join-Skew Mitigation Kernel.

Mitigates straggler reducers in skewed clinical joins (e.g., academic trauma hubs
or mega-clinics representing >60% of hospital encounters) by:
  1. Detecting heavy-hitter join keys whose cardinality exceeds `skew_threshold_ratio * mean_count`
  2. Salting ONLY heavy-hitter rows across `0..salt_buckets-1` on the fact side
  3. Replicating ONLY heavy-hitter rows across `0..salt_buckets-1` on the dimension side
     (leaving cold keys unsalted at bucket 0 to avoid unnecessary dimension blow-up)
  4. Enabling Spark 3.5 AQE (`adaptive.enabled`, `skewJoin.enabled`, `coalescePartitions.enabled`)
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


@dataclass(frozen=True)
class SkewDiagnostics:
    total_fact_rows: int
    distinct_keys: int
    mean_rows_per_key: float
    max_rows_per_key: int
    skew_ratio: float
    hot_keys: list[Any]
    salt_buckets_applied: int


def enable_aqe_skew_config(spark: SparkSession) -> None:
    """Configure Spark 3.5 Adaptive Query Execution and skew join parameters."""
    min_parallelism = max(4, spark.sparkContext.defaultParallelism)
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
    spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
    spark.conf.set("spark.sql.adaptive.coalescePartitions.parallelismFirst", "false")
    spark.conf.set("spark.sql.adaptive.coalescePartitions.minPartitionNum", str(min_parallelism))
    spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "64k")
    spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "2")
    spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "128k")


def inspect_key_skew(
    fact_df: DataFrame,
    join_key: str,
    skew_threshold_ratio: float = 3.0,
) -> SkewDiagnostics:
    """
    Inspect `fact_df` key distribution in a single grouped aggregation to identify
    heavy-hitter join keys exceeding `skew_threshold_ratio * mean_rows_per_key`.
    """
    key_counts_df = (
        fact_df.filter(F.col(join_key).isNotNull())
        .groupBy(join_key)
        .count()
    )
    rows = key_counts_df.collect()
    if not rows:
        return SkewDiagnostics(
            total_fact_rows=0,
            distinct_keys=0,
            mean_rows_per_key=0.0,
            max_rows_per_key=0,
            skew_ratio=1.0,
            hot_keys=[],
            salt_buckets_applied=1,
        )

    total_rows = sum(int(r["count"]) for r in rows)
    distinct_keys = len(rows)
    mean_count = total_rows / max(distinct_keys, 1)
    max_count = max(int(r["count"]) for r in rows)
    skew_ratio = max_count / max(mean_count, 1e-9)

    cutoff = max(mean_count * skew_threshold_ratio, 2.0)
    hot_keys = sorted(
        [r[join_key] for r in rows if int(r["count"]) >= cutoff],
        key=lambda x: str(x),
    )

    return SkewDiagnostics(
        total_fact_rows=total_rows,
        distinct_keys=distinct_keys,
        mean_rows_per_key=round(mean_count, 2),
        max_rows_per_key=max_count,
        skew_ratio=round(skew_ratio, 2),
        hot_keys=hot_keys,
        salt_buckets_applied=1,
    )


def detect_skewed_keys(
    fact_df: DataFrame,
    join_key: str,
    skew_threshold_ratio: float = 3.0,
) -> list[Any]:
    """Return heavy-hitter keys in `fact_df` exceeding `skew_threshold_ratio * mean`."""
    return inspect_key_skew(fact_df, join_key, skew_threshold_ratio=skew_threshold_ratio).hot_keys


def compute_partition_skew_ratio(df: DataFrame) -> dict[str, float | int]:
    """
    Measure physical Spark partition row balance across active partitions:
    returns max, mean, non-empty partition count, and max/mean skew ratio.
    """
    part_counts = [
        int(r["cnt"])
        for r in df.select(F.spark_partition_id().alias("pid"))
        .groupBy("pid")
        .agg(F.count(F.lit(1)).alias("cnt"))
        .collect()
    ]
    if not part_counts:
        return {
            "num_non_empty_partitions": 0,
            "max_partition_rows": 0,
            "mean_partition_rows": 0.0,
            "partition_skew_ratio": 1.0,
        }
    max_rows = max(part_counts)
    mean_rows = sum(part_counts) / len(part_counts)
    return {
        "num_non_empty_partitions": len(part_counts),
        "max_partition_rows": max_rows,
        "mean_partition_rows": round(mean_rows, 2),
        "partition_skew_ratio": round(max_rows / max(mean_rows, 1.0), 2),
    }


def salted_skew_join(
    spark: SparkSession,
    fact_df: DataFrame,
    dim_df: DataFrame,
    join_key: str,
    salt_buckets: int = 8,
    skew_threshold_ratio: float = 3.0,
    how: str = "inner",
    hot_keys: list[Any] | None = None,
) -> DataFrame:
    """
    Execute an AQE-enabled, selectively salted skew-join between `fact_df` and `dim_df`
    on `join_key`. Produces exact multiset & schema equivalence to
    `fact_df.join(dim_df, on=join_key, how=how)`.
    """
    supported_joins = {"inner", "left", "left_outer", "leftouter"}
    if how.lower() not in supported_joins:
        raise ValueError(f"salted_skew_join supports join types {sorted(supported_joins)}, got '{how}'")

    enable_aqe_skew_config(spark)

    if salt_buckets <= 1:
        return fact_df.join(dim_df, on=join_key, how=how)

    detected_hot_keys = (
        hot_keys
        if hot_keys is not None
        else detect_skewed_keys(fact_df, join_key, skew_threshold_ratio=skew_threshold_ratio)
    )
    if not detected_hot_keys:
        return fact_df.join(dim_df, on=join_key, how=how)

    salt_col = "_tf_skew_salt"
    fact_hash_cols = [F.col(c) for c in fact_df.columns]
    deterministic_bucket = F.pmod(
        F.xxhash64(*fact_hash_cols, F.monotonically_increasing_id()),
        F.lit(salt_buckets),
    ).cast("int")

    is_hot_fact = F.col(join_key).isNotNull() & F.col(join_key).isin(detected_hot_keys)
    fact_salted = fact_df.withColumn(
        salt_col,
        F.when(is_hot_fact, deterministic_bucket).otherwise(F.lit(0)),
    )

    is_hot_dim = F.col(join_key).isNotNull() & F.col(join_key).isin(detected_hot_keys)
    dim_salted = dim_df.withColumn(
        salt_col,
        F.explode(
            F.when(
                is_hot_dim,
                F.sequence(F.lit(0), F.lit(salt_buckets - 1)),
            ).otherwise(F.array(F.lit(0)))
        ),
    )

    joined = fact_salted.join(dim_salted, on=[join_key, salt_col], how=how).drop(salt_col)

    ordered_cols = (
        [join_key]
        + [c for c in fact_df.columns if c != join_key]
        + [c for c in dim_df.columns if c != join_key and c not in fact_df.columns]
    )
    return joined.select(*ordered_cols)
