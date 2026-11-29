"""
Declarative Config Loader and Validator for TenantFlow (.yaml, .yml, .json).
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import yaml

from tenantflow.config.models import TenantConfig

SUPPORTED_EXTENSIONS = (".yaml", ".yml", ".json")


def get_repo_root() -> Path:
    """Return the repository root directory anchored relative to this package."""
    return Path(__file__).resolve().parents[3]


def resolve_tenants_dir(config_dir: Path | str | None = None) -> Path:
    """
    Resolve the tenant configuration directory safely even when invoked
    from outside the repository root working directory.
    """
    if config_dir is None:
        candidate = Path("tenants")
        if candidate.is_dir():
            return candidate.resolve()
        return get_repo_root() / "tenants"

    path = Path(config_dir)
    if path.is_dir():
        return path.resolve()
    if not path.is_absolute():
        repo_candidate = get_repo_root() / path
        if repo_candidate.is_dir():
            return repo_candidate.resolve()
    return path


def parse_tenant_payload(raw: str | dict[str, Any], fmt: str = "yaml") -> TenantConfig:
    """Parse and validate a raw dictionary, YAML string, or JSON string into TenantConfig."""
    if isinstance(raw, dict):
        data = raw
    elif fmt.lower() == "json":
        data = json.loads(raw)
    else:
        data = yaml.safe_load(raw)

    if not isinstance(data, dict):
        raise ValueError("Tenant configuration payload must deserialize to a mapping/object.")
    return TenantConfig(**data)


def load_tenant_config(config_path: Path | str) -> TenantConfig:
    """Load and validate a single tenant configuration file (.yaml, .yml, or .json)."""
    path = Path(config_path)
    suffix = path.suffix.lower()
    if suffix not in SUPPORTED_EXTENSIONS:
        raise ValueError(
            f"Unsupported tenant config extension '{suffix}' for {path}. "
            f"Expected one of {SUPPORTED_EXTENSIONS}."
        )
    content = path.read_text(encoding="utf-8")
    fmt = "json" if suffix == ".json" else "yaml"
    return parse_tenant_payload(content, fmt=fmt)


def load_all_tenants(config_dir: Path | str | None = None) -> dict[str, TenantConfig]:
    """
    Load all tenant configurations (.yaml, .yml, .json) in deterministic sorted order.
    Raises ValueError on duplicate tenant_id or cross-tenant storage prefix collisions.
    """
    resolved_dir = resolve_tenants_dir(config_dir)
    if not resolved_dir.exists():
        raise FileNotFoundError(f"Tenant configuration directory not found: {resolved_dir}")

    files = sorted(
        p for p in resolved_dir.iterdir()
        if p.is_file() and p.suffix.lower() in SUPPORTED_EXTENSIONS
    )

    tenants: dict[str, TenantConfig] = {}
    storage_owners: dict[str, str] = {}
    quarantine_owners: dict[str, str] = {}

    for file_path in files:
        cfg = load_tenant_config(file_path)
        if cfg.tenant_id in tenants:
            raise ValueError(f"Duplicate tenant_id '{cfg.tenant_id}' found in {file_path.name}")

        storage_key = cfg.isolation_policy.storage_prefix.rstrip("/")
        if storage_key in storage_owners:
            raise ValueError(
                f"Storage isolation violation: '{storage_key}' shared by "
                f"'{storage_owners[storage_key]}' and '{cfg.tenant_id}'"
            )
        storage_owners[storage_key] = cfg.tenant_id

        quarantine_key = cfg.dq_gates.quarantine_prefix.rstrip("/")
        if quarantine_key in quarantine_owners:
            raise ValueError(
                f"Quarantine isolation violation: '{quarantine_key}' shared by "
                f"'{quarantine_owners[quarantine_key]}' and '{cfg.tenant_id}'"
            )
        quarantine_owners[quarantine_key] = cfg.tenant_id

        tenants[cfg.tenant_id] = cfg

    return tenants


def get_tenant_by_id(tenant_id: str, config_dir: Path | str | None = None) -> TenantConfig:
    """Exact lookup of a tenant by its canonical tenant_id (never substring matching)."""
    tenants = load_all_tenants(config_dir)
    if tenant_id not in tenants:
        raise KeyError(f"Tenant '{tenant_id}' not found in {resolve_tenants_dir(config_dir)}")
    return tenants[tenant_id]
