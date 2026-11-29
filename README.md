# TenantFlow: Multi-Tenant Cloud Orchestration & Skew-Aware Execution

Declarative YAML/JSON-to-Airflow DAG compiler and **PySpark 3.5 AQE + salted join-skew execution engine** with **SLA-aware multi-tenant priority scheduling** and per-tenant **HIPAA PHI isolation** across **12 hospital tenants** (`10.58M+` simulated daily clinical records).

[![CI](https://github.com/pruthvinaggattu/tenantflow/actions/workflows/ci.yml/badge.svg)](https://github.com/pruthvinaggattu/tenantflow/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

## Architecture
- **Declarative YAML/JSON DSL (`tenants/`):** 12 hospital tenant specs totaling `10,585,000` daily records, compiled into isolated Airflow DAGs with per-tenant pools, tier queues, priority weights, and SLA deadlines.
- **HIPAA PHI Isolation:** Per-tenant HMAC-SHA256 pseudonymization (dropping cleartext `patient_id`) and bounded date jittering (`[-14, +14]` days via `F.pmod`).
- **Salted Skew-Join & AQE Kernel:** Heavy-hitter key detection + 8-bucket salting with dimension replication over Spark 3.5 AQE.
- **SLA-Aware Multi-Tenant Scheduler:** Discrete-event cluster simulator and FastAPI Control Plane (`/api/v1/tenants`, `/api/v1/metrics/cluster`).

## Measured Benchmark & Simulation Results (`tenantflow bench`)
- **PySpark Salted Skew-Join (100K Zipf-skewed rows, local mode):** Reduces partition skew ratio from **18.78× → 1.0×** across hot provider keys (`PROV-00001`, `PROV-00002`) with exact join output verification (wall-clock latency in local 2-core mode is ~neutral at `100K` rows; benefits scale on multi-node clusters where straggler executors bottleneck stages).
- **12-Tenant Discrete-Event SLA Simulation (`10,585,000` daily records):** **+43.7%** cluster utilization gain, **−39.6%** scheduler latency reduction, and **99.92%** SLA reliability vs. static FIFO allocation.

## Quickstart
```bash
# Inspect all 12 hospital tenant configurations
tenantflow plan

# Compile isolated Airflow DAGs & pool manifests
tenantflow deploy

# Run PySpark AQE skew-join & 12-tenant SLA scheduler benchmark
tenantflow bench
```
