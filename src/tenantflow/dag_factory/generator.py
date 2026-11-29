"""
Dynamic DAG, Isolated Airflow Pool Manifest, and PySpark Spec Batch Generator.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from tenantflow.config.models import TenantConfig
from tenantflow.dag_factory.compiler import (
    build_spark_job_spec,
    compile_dag,
    compute_pool_slots,
)
from tenantflow.scheduler.sla_scheduler import calculate_priority_score


def build_pools_manifest(tenants: dict[str, TenantConfig]) -> dict[str, dict[str, Any]]:
    """
    Generate the Airflow pools manifest (`airflow pools import pools_manifest.json` compatible)
    defining isolated execution slots per hospital tenant.
    """
    manifest: dict[str, dict[str, Any]] = {}
    for tenant_id, cfg in sorted(tenants.items()):
        priority_score = calculate_priority_score(cfg)
        manifest[cfg.pool_name] = {
            "slots": compute_pool_slots(cfg),
            "description": (
                f"Isolated TenantFlow pool for {cfg.name} "
                f"(tier={cfg.tier.value}, sla={cfg.sla_target_minutes}m, queue={cfg.queue_name})"
            ),
            "include_deferred": False,
            "tenant_id": tenant_id,
            "tier": cfg.tier.value,
            "queue": cfg.queue_name,
            "priority_weight": int(round(priority_score)),
        }
    return manifest


def generate_all_dags(tenants: dict[str, TenantConfig], output_dir: Path) -> int:
    """
    Compile and write:
      1. One isolated Airflow DAG module (`dag_<tenant_id>.py`) per tenant
      2. `pools_manifest.json` defining Airflow pool slot capacities
      3. `spark_specs/<tenant_id>_spark_spec.json` defining PySpark job runner specs
    Returns the number of generated tenant DAGs.
    """
    output_dir.mkdir(parents=True, exist_ok=True)
    specs_dir = output_dir / "spark_specs"
    specs_dir.mkdir(parents=True, exist_ok=True)

    count = 0
    for tenant_id, cfg in sorted(tenants.items()):
        dag_code = compile_dag(cfg)
        (output_dir / f"dag_{tenant_id}.py").write_text(dag_code, encoding="utf-8")

        spark_spec = build_spark_job_spec(cfg)
        (specs_dir / f"{tenant_id}_spark_spec.json").write_text(
            json.dumps(spark_spec, indent=2),
            encoding="utf-8",
        )
        count += 1

    pools_manifest = build_pools_manifest(tenants)
    (output_dir / "pools_manifest.json").write_text(
        json.dumps(pools_manifest, indent=2),
        encoding="utf-8",
    )
    return count
