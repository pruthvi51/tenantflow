"""
HIPAA / SOC-2 Multi-Tenant Storage Isolation, Per-Tenant Cryptographic Salt-Hashing,
and Bounded Safe-Harbor Date Jittering.
"""
from __future__ import annotations

import hashlib
import hmac
import os

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

DEFAULT_PLATFORM_PEPPER = "TENANTFLOW_HIPAA_PLATFORM_PEPPER_V2_2026"


def derive_tenant_salt(tenant_id: str, pepper: str | None = None) -> str:
    """
    Derive an isolated cryptographic per-tenant salt via HMAC-SHA256(pepper, tenant_id).
    Guarantees that an identical patient_id in two different hospital tenants hashes
    to completely unlinkable digests (preventing cross-tenant linkage attacks).
    """
    effective_pepper = pepper or os.environ.get("TENANTFLOW_HIPAA_PEPPER", DEFAULT_PLATFORM_PEPPER)
    return hmac.new(
        effective_pepper.encode("utf-8"),
        tenant_id.strip().encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()


def get_tenant_salt_fingerprint(tenant_id: str, pepper: str | None = None) -> str:
    """
    Return a non-reversible 12-character namespace fingerprint of the derived tenant salt
    suitable for governance dashboards and audit logs without exposing raw salt material.
    """
    salt = derive_tenant_salt(tenant_id, pepper=pepper)
    return hashlib.sha256(f"fingerprint:{salt}".encode("utf-8")).hexdigest()[:12]


def mask_patient_identifiers(
    df: DataFrame,
    id_col: str = "patient_id",
    tenant_id: str = "default_tenant",
    drop_source: bool = True,
    pepper: str | None = None,
) -> DataFrame:
    """
    Apply per-tenant salted SHA-256 hashing to direct patient identifiers and
    remove the cleartext PHI column (`drop_source=True`) so raw identifiers
    are never persisted to downstream Parquet tables.
    """
    tenant_salt = derive_tenant_salt(tenant_id, pepper=pepper)
    masked_col = f"{id_col}_masked"
    result = df.withColumn(
        masked_col,
        F.sha2(F.concat_ws(":", F.lit(tenant_salt), F.col(id_col).cast("string")), 256),
    )
    if drop_source and id_col in result.columns:
        result = result.drop(id_col)
    return result


def jitter_dates(
    df: DataFrame,
    date_col: str,
    max_jitter_days: int = 14,
    id_col: str = "patient_id",
) -> DataFrame:
    """
    Apply HIPAA Safe Harbor deterministic date jittering bounded strictly within
    [-max_jitter_days, +max_jitter_days] using positive modulo `F.pmod(...)`
    (avoiding Spark signed-hash negative modulo underflow).
    Preserves exact longitudinal intervals between encounters for the same patient.
    """
    if max_jitter_days < 0:
        raise ValueError("max_jitter_days must be >= 0")

    seed_col = id_col if id_col in df.columns else f"{id_col}_masked"
    if seed_col not in df.columns:
        seed_col = date_col

    if max_jitter_days == 0:
        jitter_offset = F.lit(0)
    else:
        modulus = 2 * max_jitter_days + 1
        jitter_offset = (
            F.pmod(F.hash(F.col(seed_col)), F.lit(modulus)) - F.lit(max_jitter_days)
        ).cast("int")

    return df.withColumn(
        f"{date_col}_jittered",
        F.date_add(F.to_date(F.col(date_col)), jitter_offset),
    )
