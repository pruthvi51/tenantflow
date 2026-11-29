"""
Pydantic v2 Models for TenantFlow Declarative DSL.
"""
from __future__ import annotations

import re
from enum import Enum

from pydantic import BaseModel, Field, field_validator, model_validator

TENANT_ID_PATTERN = re.compile(r"^[a-z0-9][a-z0-9_]{2,62}$")


class TenantTier(str, Enum):
    ENTERPRISE = "ENTERPRISE"
    STANDARD = "STANDARD"
    LITE = "LITE"


class ResourceConfig(BaseModel):
    executor_cores: int = Field(default=4, ge=1, le=32)
    executor_memory_gb: int = Field(default=8, ge=2, le=128)
    executor_instances: int = Field(default=4, ge=1, le=64)
    shuffle_partitions: int = Field(default=32, ge=2, le=512)
    aqe_enabled: bool = True
    skew_salt_buckets: int = Field(default=8, ge=1, le=64)
    skew_threshold_ratio: float = Field(default=3.0, ge=1.1, le=50.0)
    hotspot_provider_share: float = Field(default=0.35, ge=0.0, le=0.95)


class IsolationPolicy(BaseModel):
    storage_prefix: str = Field(min_length=5)
    phi_masking: str = Field(default="STRICT_SALTED_SHA256")
    date_jitter_days: int = Field(default=14, ge=0, le=365)

    @field_validator("phi_masking")
    @classmethod
    def validate_phi_masking(cls, value: str) -> str:
        allowed = {"STRICT_SALTED_SHA256", "HMAC_SHA256"}
        if value not in allowed:
            raise ValueError(f"Unsupported phi_masking mode '{value}'. Expected one of {sorted(allowed)}")
        return value


class DQGatesConfig(BaseModel):
    null_threshold_pct: float = Field(default=0.01, ge=0.0, le=1.0)
    quarantine_enabled: bool = True
    quarantine_prefix: str = Field(min_length=5)


class TenantConfig(BaseModel):
    tenant_id: str
    name: str = Field(min_length=2)
    tier: TenantTier
    sla_target_minutes: int = Field(ge=5, le=1440)
    daily_record_volume: int = Field(ge=1000)
    source_system: str = Field(default="EPIC_CLARITY")
    ehr_source_tables: list[str] = Field(
        default_factory=lambda: ["clinical_encounters", "providers_dim", "claims_billing"]
    )
    schedule_cron: str | None = None
    airflow_pool_slots: int | None = Field(default=None, ge=1, le=128)
    resource_config: ResourceConfig
    isolation_policy: IsolationPolicy
    dq_gates: DQGatesConfig

    @field_validator("tenant_id")
    @classmethod
    def validate_tenant_id(cls, value: str) -> str:
        if not TENANT_ID_PATTERN.match(value):
            raise ValueError(
                f"Invalid tenant_id '{value}': must match {TENANT_ID_PATTERN.pattern}"
            )
        return value

    @model_validator(mode="after")
    def validate_storage_isolation(self) -> TenantConfig:
        storage = self.isolation_policy.storage_prefix.rstrip("/")
        quarantine = self.dq_gates.quarantine_prefix.rstrip("/")
        if storage == quarantine:
            raise ValueError(
                "isolation_policy.storage_prefix and dq_gates.quarantine_prefix must be distinct paths"
            )
        return self

    @property
    def pool_name(self) -> str:
        return f"tenant_{self.tenant_id}_pool"

    @property
    def queue_name(self) -> str:
        return f"tier_{self.tier.value.lower()}"

    @property
    def effective_cron(self) -> str:
        if self.schedule_cron:
            return self.schedule_cron
        if self.tier == TenantTier.ENTERPRISE:
            return "*/15 * * * *"
        if self.tier == TenantTier.STANDARD:
            return "0 * * * *"
        return "0 */2 * * *"
