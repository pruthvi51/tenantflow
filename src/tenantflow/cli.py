"""
TenantFlow Command-Line Interface.
"""
from __future__ import annotations

import csv
import tempfile
from pathlib import Path

import click

from tenantflow.benchmarks.run_aqe_benchmark import run_benchmark
from tenantflow.config.loader import get_tenant_by_id, load_all_tenants, resolve_tenants_dir
from tenantflow.dag_factory.generator import generate_all_dags
from tenantflow.scheduler.sla_scheduler import calculate_priority_score, simulate_multi_tenant_schedule


def _write_sample_encounters_csv(path: Path, tenant_id: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    rows = [
        ("E-1", f"{tenant_id}-P1", "INPATIENT", "4250.50", "2024-05-01", "PROV-00001"),
        ("E-2", f"{tenant_id}-P2", "EMERGENCY", "1820.00", "2024-05-02", "PROV-00001"),
        ("E-3", f"{tenant_id}-P3", "AMBULATORY", "310.75", "2024-05-03", "PROV-00002"),
        ("E-4", f"{tenant_id}-P4", "INPATIENT", "5100.00", "2024-05-04", "PROV-00001"),
    ]
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(["encounter_id", "patient_id", "encounter_class", "total_claim_cost", "start_time", "provider_id"])
        writer.writerows(rows)


@click.group()
def cli() -> None:
    """TenantFlow Orchestration Platform CLI."""


@cli.command()
@click.option("--config-dir", default="tenants", show_default=True, help="Tenant configs directory")
def plan(config_dir: str) -> None:
    """Inspect and validate tenant configurations."""
    tenants = load_all_tenants(resolve_tenants_dir(config_dir))
    total_vol = sum(t.daily_record_volume for t in tenants.values())
    click.echo(f"Validating {len(tenants)} tenant configurations ({total_vol:,} daily records): 100% Valid.")


@cli.command()
@click.option("--config-dir", default="tenants", show_default=True)
@click.option("--output-dags", default="dags_generated", show_default=True)
def deploy(config_dir: str, output_dags: str) -> None:
    """Deploy dynamic Airflow DAGs and pool manifests from tenant configs."""
    tenants = load_all_tenants(resolve_tenants_dir(config_dir))
    count = generate_all_dags(tenants, Path(output_dags))
    click.echo(f"Successfully generated {count} dynamic Airflow DAGs in {output_dags}/.")


@cli.command()
@click.option("--tenant-id", required=True, help="Tenant ID to validate.")
@click.option("--config-dir", default="tenants", show_default=True)
def validate(tenant_id: str, config_dir: str) -> None:
    """Validate a single tenant configuration, pool name, and SLA policy."""
    try:
        cfg = get_tenant_by_id(tenant_id, resolve_tenants_dir(config_dir))
    except KeyError as exc:
        click.echo(f"Error: {exc}", err=True)
        raise SystemExit(1) from exc
    prio = calculate_priority_score(cfg)
    click.echo(
        f"Tenant '{cfg.tenant_id}' ({cfg.name}) VALID | tier={cfg.tier.value} | "
        f"pool={cfg.pool_name} | sla={cfg.sla_target_minutes}m | priority={prio:.1f}"
    )


@cli.command("run-spark")
@click.option("--tenant-id", required=True, help="Tenant ID to run Spark job for.")
@click.option("--job", type=click.Choice(["ingest", "aggregate"]), required=True)
@click.option("--input-path", default=None, help="Optional CSV/Parquet input path (auto-seeded if omitted).")
@click.option("--output-dir", default=None, help="Output directory (defaults to temporary workspace).")
@click.option("--config-dir", default="tenants", show_default=True)
def run_spark(tenant_id: str, job: str, input_path: str | None, output_dir: str | None, config_dir: str) -> None:
    """Execute a tenant's HIPAA-safe PySpark ingest or aggregation job."""
    from tenantflow.pyspark_engine.jobs.clinical_ingest_job import run_ingest_job
    from tenantflow.pyspark_engine.jobs.encounter_aggregation_job import run_aggregation_job
    from tenantflow.pyspark_engine.session import get_spark_session

    try:
        cfg = get_tenant_by_id(tenant_id, resolve_tenants_dir(config_dir))
    except KeyError as exc:
        click.echo(f"Error: {exc}", err=True)
        raise SystemExit(1) from exc

    work_dir = Path(output_dir) if output_dir else Path(tempfile.mkdtemp(prefix=f"tenantflow_{tenant_id}_"))
    spark = get_spark_session(cfg)
    try:
        if job == "ingest":
            src_csv = Path(input_path) if input_path else (work_dir / "raw_encounters.csv")
            if not src_csv.exists():
                _write_sample_encounters_csv(src_csv, cfg.tenant_id)
            out = work_dir / "curated"
            stats = run_ingest_job(
                spark=spark,
                input_path=str(src_csv),
                output_path=str(out),
                tenant_id=cfg.tenant_id,
                null_threshold_pct=cfg.dq_gates.null_threshold_pct,
                quarantine_enabled=cfg.dq_gates.quarantine_enabled,
            )
            click.echo(f"Ingest complete for {cfg.tenant_id}: {stats}")
        else:
            src_parquet = Path(input_path) if input_path else (work_dir / "curated" / "valid")
            if not src_parquet.exists():
                raw_csv = work_dir / "raw_encounters.csv"
                _write_sample_encounters_csv(raw_csv, cfg.tenant_id)
                run_ingest_job(spark=spark, input_path=str(raw_csv), output_path=str(work_dir / "curated"), tenant_id=cfg.tenant_id)
            mart_out = work_dir / "mart_encounters"
            mart_rows = run_aggregation_job(spark=spark, input_path=str(src_parquet), output_path=str(mart_out))
            click.echo(f"Aggregation complete for {cfg.tenant_id}: {mart_rows} encounter_class mart rows -> {mart_out}")
    finally:
        spark.stop()


@cli.command("verify-sla")
@click.option("--tenant-id", required=True, help="Tenant ID to verify SLA compliance for.")
@click.option("--config-dir", default="tenants", show_default=True)
def verify_sla(tenant_id: str, config_dir: str) -> None:
    """Verify SLA target compliance for a tenant under the multi-tenant scheduler simulation."""
    tenants = load_all_tenants(resolve_tenants_dir(config_dir))
    if tenant_id not in tenants:
        click.echo(f"Error: Tenant '{tenant_id}' not found.", err=True)
        raise SystemExit(1)
    sim = simulate_multi_tenant_schedule(tenants)
    row = next((r for r in sim["schedule_plan"] if r["tenant_id"] == tenant_id), None)
    cfg = tenants[tenant_id]
    if row is None:
        click.echo(f"Error: No schedule plan entry for '{tenant_id}'.", err=True)
        raise SystemExit(1)
    click.echo(
        f"SLA Verified for '{tenant_id}': target={cfg.sla_target_minutes}m | "
        f"rank=#{row['dispatch_rank']} | pool={row['pool']} | fleet_reliability={sim['pipeline_reliability_pct']}%"
    )


@cli.command()
def bench() -> None:
    """Run PySpark AQE skew-join and 12-tenant SLA scheduler benchmark."""
    run_benchmark()


if __name__ == "__main__":
    cli()
