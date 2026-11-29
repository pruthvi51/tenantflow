"""
TenantFlow SparkSession Factory with Dynamic Adaptive Query Execution (AQE).
"""
from __future__ import annotations

from pyspark.sql import SparkSession

from tenantflow.config.models import TenantConfig


def configure_aqe_session(
    spark: SparkSession,
    aqe_enabled: bool = True,
    shuffle_partitions: int = 32,
) -> SparkSession:
    """Apply runtime Spark 3.5 Adaptive Query Execution (AQE) settings to an active session."""
    spark.conf.set("spark.sql.adaptive.enabled", str(aqe_enabled).lower())
    spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", str(aqe_enabled).lower())
    spark.conf.set("spark.sql.adaptive.skewJoin.enabled", str(aqe_enabled).lower())
    spark.conf.set("spark.sql.shuffle.partitions", str(shuffle_partitions))
    return spark


def get_spark_session(tenant_cfg: TenantConfig, master: str = "local[2]") -> SparkSession:
    """Create or reconfigure a SparkSession tailored to a tenant's resource profile."""
    res = tenant_cfg.resource_config
    spark = (
        SparkSession.builder
        .appName(f"TenantFlow-{tenant_cfg.tenant_id}")
        .master(master)
        .config("spark.ui.enabled", "false")
        .config("spark.sql.adaptive.enabled", str(res.aqe_enabled).lower())
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        .config("spark.sql.shuffle.partitions", str(res.shuffle_partitions))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return configure_aqe_session(
        spark,
        aqe_enabled=res.aqe_enabled,
        shuffle_partitions=res.shuffle_partitions,
    )
