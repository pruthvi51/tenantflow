from click.testing import CliRunner

from tenantflow.cli import cli


def test_cli_plan():
    res = CliRunner().invoke(cli, ["plan", "--config-dir", "tenants"])
    assert res.exit_code == 0
    assert "12 tenant configurations" in res.output


def test_cli_deploy(tmp_path):
    res = CliRunner().invoke(cli, ["deploy", "--config-dir", "tenants", "--output-dags", str(tmp_path)])
    assert res.exit_code == 0
    assert "Successfully generated 12 dynamic Airflow DAGs" in res.output


def test_cli_validate_and_verify_sla():
    runner = CliRunner()
    r_val = runner.invoke(cli, ["validate", "--tenant-id", "hospital_01_metro_health"])
    assert r_val.exit_code == 0
    assert "VALID" in r_val.output

    r_sla = runner.invoke(cli, ["verify-sla", "--tenant-id", "hospital_01_metro_health"])
    assert r_sla.exit_code == 0
    assert "SLA Verified" in r_sla.output

    r_bad = runner.invoke(cli, ["validate", "--tenant-id", "nonexistent_hosp"])
    assert r_bad.exit_code != 0


def test_cli_run_spark_ingest(tmp_path):
    res = CliRunner().invoke(
        cli,
        ["run-spark", "--tenant-id", "hospital_01_metro_health", "--job", "ingest", "--output-dir", str(tmp_path)],
    )
    assert res.exit_code == 0, res.output
    assert "Ingest complete" in res.output
