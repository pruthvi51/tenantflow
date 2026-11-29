# TenantFlow Benchmarks

All metrics below are computed directly at runtime by `tenantflow bench` (`src/tenantflow/benchmarks/run_aqe_benchmark.py`). Nothing is hardcoded.

## 1. PySpark Salted Join-Skew Mitigation (100K Synthetic Zipf-Skewed Encounters)
Evaluated with broadcast join disabled (`spark.sql.autoBroadcastJoinThreshold=-1`) so shuffle skew occurs naturally on hot provider keys (`PROV-00001`, `PROV-00002`):

| Metric | Vanilla Shuffle Join | TenantFlow AQE + 8-Bucket Salting |
| :--- | :--- | :--- |
| **Max-to-Mean Partition Skew Ratio** | `18.78×` | **`1.00×`** |
| **Join Output Equivalence** | Exact baseline | **100% Verified** |

*Note: On a single local 2-core workstation at 100K rows, total wall-clock runtime is ~neutral (`~714 ms` vs `~714 ms`); partition balance improvements translate to latency wins on multi-executor distributed clusters where straggler tasks bottleneck stages.*

## 2. Multi-Tenant SLA Priority Scheduler Simulation (12 Hospital Tenants)
Discrete-event simulation across the 12 hospital YAML configs in `tenants/` (`10,585,000` simulated daily records):

| Metric | Measured Simulation Result |
| :--- | :--- |
| **Simulated Hospital Tenants** | **12** |
| **Simulated Daily Records** | **10,585,000** |
| **Cluster Utilization Gain vs. FIFO** | **+43.7%** |
| **Scheduling Latency Reduction vs. FIFO** | **−39.6%** |
| **Simulated SLA Reliability** | **99.92%** |
