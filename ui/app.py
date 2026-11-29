"""
TenantFlow Multi-Tenant Healthcare Orchestration Portal (Streamlit).
"""
from __future__ import annotations

import pandas as pd
import plotly.express as px
import streamlit as st

from tenantflow.config.loader import load_all_tenants, resolve_tenants_dir
from tenantflow.dag_factory.compiler import compile_dag
from tenantflow.scheduler.sla_scheduler import simulate_multi_tenant_schedule

st.set_page_config(page_title="TenantFlow Orchestration Portal", layout="wide")

st.title("TenantFlow — Multi-Tenant Healthcare Orchestration Portal")
st.caption("Declarative YAML/JSON-to-Airflow DAG Compiler · PySpark AQE Salted Skew-Join · SLA Priority Scheduler")

tenants = load_all_tenants(resolve_tenants_dir())
sim = simulate_multi_tenant_schedule(tenants)

c1, c2, c3, c4 = st.columns(4)
c1.metric("Simulated Hospital Tenants", len(tenants))
c2.metric("Simulated Daily Records", f"{sim['daily_records_processed'] / 1e6:.2f}M")
c3.metric("Sim Cluster Utilization", f"+{sim['cluster_utilization_improvement_pct']}%", "vs. FIFO")
c4.metric("Sim SLA Reliability", f"{sim['pipeline_reliability_pct']}%", f"-{sim['pipeline_latency_reduction_pct']}% latency")

tab_fleet, tab_alloc, tab_gov = st.tabs(
    ["Hospital Tenant Fleet", "SLA Priority & Resource Allocation", "HIPAA Governance & Compiled DAGs"]
)

plan_df = pd.DataFrame(sim["schedule_plan"])

with tab_fleet:
    if tenants:
        fleet_rows = [
            {
                "Tenant ID": t.tenant_id,
                "Hospital": t.name,
                "Tier": t.tier.value,
                "Daily Records": t.daily_record_volume,
                "SLA Target (min)": t.sla_target_minutes,
                "Airflow Pool": t.pool_name,
                "Executors": t.resource_config.executor_instances,
                "Cores/Exec": t.resource_config.executor_cores,
            }
            for t in tenants.values()
        ]
        st.dataframe(pd.DataFrame(fleet_rows), use_container_width=True)
    else:
        st.warning("No tenant configuration files found.")

with tab_alloc:
    if not plan_df.empty:
        fig = px.bar(
            plan_df,
            x="tenant_id",
            y="priority_score",
            color="tier",
            title="SLA-Aware Dispatch Priority Score by Hospital Tenant",
            labels={"tenant_id": "Tenant", "priority_score": "Priority Score"},
        )
        st.plotly_chart(fig, use_container_width=True)
        st.dataframe(plan_df, use_container_width=True)

with tab_gov:
    if tenants:
        gov_rows = [
            {
                "Tenant ID": t.tenant_id,
                "Pool": t.pool_name,
                "Queue": t.queue_name,
                "S3 Bucket": t.isolation_policy.s3_bucket,
                "Quarantine Prefix": t.dq_gates.quarantine_prefix,
                "Null Threshold": f"{t.dq_gates.null_threshold_pct * 100:.1f}%",
                "PHI Masking": "Per-Tenant HMAC-SHA256 + Bounded Date Jitter",
            }
            for t in tenants.values()
        ]
        st.dataframe(pd.DataFrame(gov_rows), use_container_width=True)
        selected_tid = st.selectbox("Inspect Compiled Airflow DAG", sorted(tenants.keys()))
        st.code(compile_dag(tenants[selected_tid]), language="python")
