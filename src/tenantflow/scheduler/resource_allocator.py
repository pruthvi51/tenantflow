"""
Intelligent Spark Cluster Resource Allocation Engine.
Dynamically right-sizes executor cores, memory, instances, and shuffle partitions
based on tenant record volume, SLA urgency, and skew profile.
"""
from __future__ import annotations

import math

from tenantflow.config.models import ResourceConfig, TenantConfig


def optimize_cluster_allocation(cfg: TenantConfig, available_cores: int = 64) -> ResourceConfig:
    """
    Dynamic right-sizing formula balancing volume throughput, SLA urgency, and
    multi-tenant cluster bin-packing capacity.
    """
    volume_cores = math.ceil(cfg.daily_record_volume / 320_000)
    sla_boost = 2 if cfg.sla_target_minutes <= 20 else (1 if cfg.sla_target_minutes <= 40 else 0)

    if cfg.tier.value == "ENTERPRISE":
        cores = max(6, min(volume_cores + sla_boost + 2, 16, available_cores // 2))
        mem = cores * 2
        instances = max(4, min(math.ceil(cfg.daily_record_volume / 350_000), 8))
    elif cfg.tier.value == "STANDARD":
        cores = max(4, min(volume_cores + sla_boost + 1, 8, available_cores // 4))
        mem = cores * 2
        instances = max(2, min(math.ceil(cfg.daily_record_volume / 280_000), 4))
    else:
        cores = max(2, min(volume_cores + 1, 4, max(2, available_cores // 8)))
        mem = cores * 2
        instances = 2

    shuffle_partitions = max(8, cores * instances * 2)
    return ResourceConfig(
        executor_cores=cores,
        executor_memory_gb=mem,
        executor_instances=instances,
        shuffle_partitions=shuffle_partitions,
        aqe_enabled=cfg.resource_config.aqe_enabled,
        skew_salt_buckets=cfg.resource_config.skew_salt_buckets,
        skew_threshold_ratio=cfg.resource_config.skew_threshold_ratio,
        hotspot_provider_share=cfg.resource_config.hotspot_provider_share,
    )
