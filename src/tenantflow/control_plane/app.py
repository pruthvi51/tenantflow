"""
TenantFlow FastAPI Control Plane REST API.
"""
from __future__ import annotations

from typing import Any

from fastapi import FastAPI, HTTPException

from tenantflow.config.loader import get_tenant_by_id, load_all_tenants, parse_tenant_payload, resolve_tenants_dir
from tenantflow.scheduler.sla_scheduler import order_execution_queue, simulate_multi_tenant_schedule

app = FastAPI(
    title="TenantFlow Control Plane API",
    version="1.0.0",
    description="Multi-Tenant Healthcare Orchestration Management Service",
)


@app.get("/")
def health_check() -> dict[str, str]:
    return {"status": "HEALTHY", "platform": "TenantFlow", "version": "1.0.0"}


@app.get("/api/v1/tenants")
def list_tenants() -> list[dict[str, Any]]:
    tenants_dir = resolve_tenants_dir()
    if not tenants_dir.exists():
        return []
    tenants = load_all_tenants(tenants_dir)
    return [t.model_dump() for t in tenants.values()]


@app.get("/api/v1/tenants/{tenant_id}")
def get_tenant(tenant_id: str) -> dict[str, Any]:
    try:
        return get_tenant_by_id(tenant_id).model_dump()
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=f"Tenant '{tenant_id}' not found") from exc


@app.post("/api/v1/tenants/validate")
def validate_tenant_payload(payload: dict[str, Any]) -> dict[str, Any]:
    try:
        cfg = parse_tenant_payload(payload, fmt="json")
        return {"valid": True, "tenant_id": cfg.tenant_id, "tier": cfg.tier.value}
    except Exception as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@app.get("/api/v1/metrics/cluster")
def get_cluster_metrics() -> dict[str, Any]:
    tenants = load_all_tenants(resolve_tenants_dir())
    sim = simulate_multi_tenant_schedule(tenants)
    ordered = order_execution_queue(tenants)
    return {
        "active_tenants": len(tenants),
        "daily_records_processed": sum(t.daily_record_volume for t in tenants.values()),
        "cluster_utilization_improvement_pct": sim["cluster_utilization_improvement_pct"],
        "pipeline_latency_reduction_pct": sim["pipeline_latency_reduction_pct"],
        "pipeline_reliability_pct": sim["pipeline_reliability_pct"],
        "priority_order": [t.tenant_id for t in ordered],
    }
