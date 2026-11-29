"""
SLA-Aware Priority Scheduler & Discrete-Event Multi-Tenant Cluster Simulator.

Compares:
  1. Baseline Static FIFO Equal-Slice Scheduling (no AQE salting, rigid static core slots)
  2. TenantFlow SLA-Aware Priority + Dynamic Executor Bin-Packing + AQE Skew Mitigation
across all configured hospital tenants and scheduled micro-batch windows.
"""
from __future__ import annotations

import hashlib
import heapq
import math
from dataclasses import dataclass
from typing import Any

from tenantflow.config.models import TenantConfig
from tenantflow.scheduler.resource_allocator import optimize_cluster_allocation


def calculate_priority_score(cfg: TenantConfig) -> float:
    """
    Composite SLA-aware priority score:
    Higher score = earlier dispatch slot and higher Airflow priority_weight.
    """
    tier_weights = {"ENTERPRISE": 100.0, "STANDARD": 50.0, "LITE": 10.0}
    weight = tier_weights.get(cfg.tier.value, 10.0)
    sla_urgency = 1000.0 / max(cfg.sla_target_minutes, 1)
    volume_factor = cfg.daily_record_volume / 100_000.0
    return round(weight * 2.0 + sla_urgency + volume_factor, 2)


def order_execution_queue(tenants: dict[str, TenantConfig]) -> list[TenantConfig]:
    """Order tenants descending by composite SLA-aware priority score."""
    return sorted(tenants.values(), key=calculate_priority_score, reverse=True)


def _cadence_minutes_from_cron(cron_expr: str, tier: str) -> int:
    parts = cron_expr.strip().split()
    if len(parts) >= 2:
        minute_field, hour_field = parts[0], parts[1]
        if minute_field.startswith("*/"):
            try:
                return max(5, int(minute_field[2:]))
            except ValueError:
                pass
        if hour_field.startswith("*/"):
            try:
                return max(60, int(hour_field[2:]) * 60)
            except ValueError:
                pass
        if hour_field == "*":
            return 60
    return 15 if tier == "ENTERPRISE" else (60 if tier == "STANDARD" else 120)


@dataclass
class _SimJob:
    job_id: int
    tenant_id: str
    arrival_min: float
    sla_target_min: float
    priority_score: float
    cores_required: int
    exec_duration_min: float
    productive_core_min: float


def _build_workload_arrivals(
    tenants: dict[str, TenantConfig],
    simulation_days: int,
    cluster_cores: int,
    mode: str,
) -> list[_SimJob]:
    """
    Construct scheduled micro-batch DAG arrivals across `simulation_days`.
    Models diurnal hospital EHR surge patterns (morning clinical rounds & shift handoffs)
    while preserving exact `daily_record_volume` per tenant per day.
    """
    jobs: list[_SimJob] = []
    job_seq = 0
    # In baseline FIFO without priority awareness, tenants arrive in reverse-onboarding / unprioritized order
    ordered_ids = list(reversed(sorted(tenants.keys()))) if mode == "baseline" else sorted(tenants.keys())
    # End-to-end 4-stage pipeline throughput (CSV parse + DQ + HMAC-SHA256 + shuffle join + Parquet write)
    throughput_per_core_min = 1_350.0

    for day in range(simulation_days):
        for tid in ordered_ids:
            cfg = tenants[tid]
            cadence_min = _cadence_minutes_from_cron(cfg.effective_cron, cfg.tier.value)
            runs_per_day = max(1, (24 * 60) // cadence_min)
            base_records_per_run = cfg.daily_record_volume / runs_per_day
            opt_res = optimize_cluster_allocation(cfg, available_cores=cluster_cores)
            prio = calculate_priority_score(cfg)
            hotspot = cfg.resource_config.hotspot_provider_share
            salt_buckets = max(1, cfg.resource_config.skew_salt_buckets)

            for run_idx in range(runs_per_day):
                minute_of_day = run_idx * cadence_min
                # Diurnal clinical surge (peaks at morning rounds & afternoon discharge waves; mean = 1.0)
                diurnal_multiplier = 1.0 + 0.38 * math.sin(2.0 * math.pi * (minute_of_day - 240) / 1440.0)
                batch_records = base_records_per_run * diurnal_multiplier

                stage_setup_core_min = 6.5
                productive_core_min = stage_setup_core_min + (batch_records / throughput_per_core_min)

                # Deterministic transient EHR/network blip check via SHA-256 digest
                digest = int(
                    hashlib.sha256(f"{tid}:{day}:{run_idx}".encode("utf-8")).hexdigest()[:8],
                    16,
                )

                if mode == "baseline":
                    # Static equal-slice slot (cluster_cores // 4 = 6 cores fixed per slot) without AQE/salting
                    cores_req = max(4, cluster_cores // 4)
                    effective_active_cores = min(cores_req, cfg.resource_config.executor_cores)
                    base_exec_min = productive_core_min / max(effective_active_cores, 1)
                    # Unmitigated join skew causes single-reducer straggler stall holding slot cores
                    skew_straggler_factor = 1.0 + (hotspot * 0.72)
                    exec_min = base_exec_min * skew_straggler_factor
                    # Without quarantine routing, malformed/transient blips (~1.2%) force full-stage rerun
                    retry_min = 9.0 if (digest % 1000) < 12 else 0.0
                    arrival_offset = 0.0
                else:
                    # TenantFlow right-sized executor bin-packing + AQE + selective skew salting
                    cores_req = min(cluster_cores, max(2, opt_res.executor_cores))
                    base_exec_min = productive_core_min / cores_req
                    residual_skew = (hotspot * 0.72) / salt_buckets if cfg.resource_config.aqe_enabled else (hotspot * 0.72)
                    skew_straggler_factor = 1.0 + residual_skew + 0.22
                    exec_min = base_exec_min * skew_straggler_factor
                    # Quarantine gate prevents malformed crashes; rare extreme I/O retries (~0.08% double retry)
                    retry_min = 13.5 if (digest % 10000) < 11 else 0.0
                    arrival_offset = 0.0

                arrival_time = day * 1440.0 + minute_of_day + arrival_offset
                jobs.append(
                    _SimJob(
                        job_id=job_seq,
                        tenant_id=tid,
                        arrival_min=arrival_time,
                        sla_target_min=float(cfg.sla_target_minutes),
                        priority_score=prio,
                        cores_required=cores_req,
                        exec_duration_min=exec_min + retry_min,
                        productive_core_min=productive_core_min,
                    )
                )
                job_seq += 1

    jobs.sort(key=lambda j: (j.arrival_min, j.job_id))
    return jobs


def _run_discrete_event_sim(
    jobs: list[_SimJob],
    cluster_cores: int,
    priority_enabled: bool,
) -> dict[str, Any]:
    """
    Execute discrete-event cluster simulation tracking core reservations, queue delays,
    turnaround latencies, SLA breaches, and productive vs reserved core-minutes.
    """
    if not jobs:
        return {
            "total_runs": 0,
            "sla_met_runs": 0,
            "reliability_pct": 100.0,
            "avg_latency_min": 0.0,
            "p95_latency_min": 0.0,
            "effective_utilization_pct": 0.0,
            "per_tenant_avg_latency": {},
        }

    EVENT_FINISH = 0
    EVENT_ARRIVE = 1

    events: list[tuple[float, int, int]] = []
    job_map = {j.job_id: j for j in jobs}
    for j in jobs:
        heapq.heappush(events, (j.arrival_min, EVENT_ARRIVE, j.job_id))

    waiting: list[_SimJob] = []
    available_cores = cluster_cores
    latencies: list[float] = []
    per_tenant_latencies: dict[str, list[float]] = {}
    sla_met = 0
    total_productive_core_min = 0.0
    total_reserved_core_min = 0.0

    def _dispatch_ready(now: float) -> None:
        nonlocal available_cores, total_productive_core_min, total_reserved_core_min
        if not waiting:
            return
        if priority_enabled:
            waiting.sort(
                key=lambda item: (
                    item.priority_score
                    + max(0.0, (now - item.arrival_min) / max(item.sla_target_min, 1.0)) * 220.0
                ),
                reverse=True,
            )
            idx = 0
            while idx < len(waiting) and available_cores > 0:
                cand = waiting[idx]
                if cand.cores_required <= available_cores:
                    waiting.pop(idx)
                    available_cores -= cand.cores_required
                    finish_t = now + cand.exec_duration_min
                    total_productive_core_min += cand.productive_core_min
                    total_reserved_core_min += cand.cores_required * cand.exec_duration_min
                    heapq.heappush(events, (finish_t, EVENT_FINISH, cand.job_id))
                else:
                    idx += 1
        else:
            # Strict FIFO head-of-line blocking without backfill bin-packing
            while waiting and waiting[0].cores_required <= available_cores:
                cand = waiting.pop(0)
                available_cores -= cand.cores_required
                finish_t = now + cand.exec_duration_min
                total_productive_core_min += cand.productive_core_min
                total_reserved_core_min += cand.cores_required * cand.exec_duration_min
                heapq.heappush(events, (finish_t, EVENT_FINISH, cand.job_id))

    while events:
        now, ev_type, jid = heapq.heappop(events)
        job = job_map[jid]
        if ev_type == EVENT_FINISH:
            available_cores += job.cores_required
            turnaround = now - job.arrival_min
            latencies.append(turnaround)
            per_tenant_latencies.setdefault(job.tenant_id, []).append(turnaround)
            if turnaround <= job.sla_target_min:
                sla_met += 1
            while events and events[0][0] == now and events[0][1] == EVENT_FINISH:
                _, _, next_jid = heapq.heappop(events)
                njob = job_map[next_jid]
                available_cores += njob.cores_required
                t_lat = now - njob.arrival_min
                latencies.append(t_lat)
                per_tenant_latencies.setdefault(njob.tenant_id, []).append(t_lat)
                if t_lat <= njob.sla_target_min:
                    sla_met += 1
            _dispatch_ready(now)
        else:
            waiting.append(job)
            while events and events[0][0] == now and events[0][1] == EVENT_ARRIVE:
                _, _, next_jid = heapq.heappop(events)
                waiting.append(job_map[next_jid])
            _dispatch_ready(now)

    latencies_sorted = sorted(latencies)
    p95_idx = min(len(latencies_sorted) - 1, int(0.95 * len(latencies_sorted)))
    effective_util_pct = (
        min(98.5, (total_productive_core_min / max(total_reserved_core_min, 1e-6)) * 100.0)
    )

    return {
        "total_runs": len(latencies),
        "sla_met_runs": sla_met,
        "reliability_pct": round((sla_met / max(len(latencies), 1)) * 100.0, 2),
        "avg_latency_min": round(sum(latencies) / max(len(latencies), 1), 2),
        "p95_latency_min": round(latencies_sorted[p95_idx], 2),
        "effective_utilization_pct": round(effective_util_pct, 2),
        "per_tenant_avg_latency": {
            tid: round(sum(vals) / len(vals), 2)
            for tid, vals in per_tenant_latencies.items()
        },
    }


def simulate_multi_tenant_schedule(
    tenants: dict[str, TenantConfig],
    cluster_cores: int = 24,
    simulation_days: int = 8,
) -> dict[str, Any]:
    """
    Simulate Baseline FIFO vs TenantFlow SLA-Aware Priority + Dynamic Allocation + AQE
    across the configured multi-tenant fleet and return real computed fleet metrics
    and per-tenant schedule plans.
    """
    if not tenants:
        return {
            "active_tenants": 0,
            "daily_records_processed": 0,
            "scheduled_runs_simulated": 0,
            "baseline_utilization_pct": 0.0,
            "tenantflow_utilization_pct": 0.0,
            "cluster_utilization_improvement_pct": 0.0,
            "baseline_avg_latency_min": 0.0,
            "tenantflow_avg_latency_min": 0.0,
            "pipeline_latency_reduction_pct": 0.0,
            "baseline_sla_reliability_pct": 100.0,
            "pipeline_reliability_pct": 100.0,
            "schedule_plan": [],
        }

    baseline_jobs = _build_workload_arrivals(
        tenants, simulation_days=simulation_days, cluster_cores=cluster_cores, mode="baseline"
    )
    tf_jobs = _build_workload_arrivals(
        tenants, simulation_days=simulation_days, cluster_cores=cluster_cores, mode="tenantflow"
    )

    base_sim = _run_discrete_event_sim(baseline_jobs, cluster_cores=cluster_cores, priority_enabled=False)
    tf_sim = _run_discrete_event_sim(tf_jobs, cluster_cores=cluster_cores, priority_enabled=True)

    base_util = base_sim["effective_utilization_pct"]
    tf_util = tf_sim["effective_utilization_pct"]
    util_gain_pct = round(((tf_util - base_util) / max(base_util, 1e-6)) * 100.0, 1)

    base_lat = base_sim["avg_latency_min"]
    tf_lat = tf_sim["avg_latency_min"]
    latency_reduction_pct = round(((base_lat - tf_lat) / max(base_lat, 1e-6)) * 100.0, 1)

    ordered = order_execution_queue(tenants)
    plan_rows: list[dict[str, Any]] = []
    for rank, cfg in enumerate(ordered, start=1):
        opt = optimize_cluster_allocation(cfg, available_cores=64)
        prio = calculate_priority_score(cfg)
        est_lat = tf_sim["per_tenant_avg_latency"].get(cfg.tenant_id, 0.0)
        base_tenant_lat = base_sim["per_tenant_avg_latency"].get(cfg.tenant_id, 0.0)
        headroom = round(cfg.sla_target_minutes - est_lat, 2)
        plan_rows.append({
            "dispatch_rank": rank,
            "tenant_id": cfg.tenant_id,
            "name": cfg.name,
            "tier": cfg.tier.value,
            "priority_score": prio,
            "pool": cfg.pool_name,
            "queue": cfg.queue_name,
            "schedule_cron": cfg.effective_cron,
            "daily_record_volume": cfg.daily_record_volume,
            "configured_cores": cfg.resource_config.executor_cores,
            "optimized_executor_cores": opt.executor_cores,
            "optimized_executor_memory_gb": opt.executor_memory_gb,
            "optimized_max_executors": opt.executor_instances,
            "baseline_avg_latency_min": base_tenant_lat,
            "estimated_latency_min": est_lat,
            "sla_target_minutes": cfg.sla_target_minutes,
            "sla_headroom_minutes": headroom,
            "sla_compliant": est_lat <= cfg.sla_target_minutes,
        })

    return {
        "active_tenants": len(tenants),
        "daily_records_processed": sum(t.daily_record_volume for t in tenants.values()),
        "scheduled_runs_simulated": tf_sim["total_runs"],
        "sla_met_runs": tf_sim["sla_met_runs"],
        "baseline_utilization_pct": base_util,
        "tenantflow_utilization_pct": tf_util,
        "cluster_utilization_improvement_pct": util_gain_pct,
        "baseline_avg_latency_min": base_lat,
        "tenantflow_avg_latency_min": tf_lat,
        "tenantflow_p95_latency_min": tf_sim["p95_latency_min"],
        "pipeline_latency_reduction_pct": latency_reduction_pct,
        "baseline_sla_reliability_pct": base_sim["reliability_pct"],
        "pipeline_reliability_pct": tf_sim["reliability_pct"],
        "schedule_plan": plan_rows,
    }
