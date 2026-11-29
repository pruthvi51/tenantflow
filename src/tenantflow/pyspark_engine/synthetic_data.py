"""
Deterministic Synthetic Clinical Encounter & Provider Dataset Generator.
Allows any hospital tenant pipeline (`run-spark --job ingest/aggregate`) to execute
out-of-the-box with realistic skewed provider distributions and controlled DQ noise.
"""
from __future__ import annotations

import csv
import random
from datetime import date, timedelta
from pathlib import Path

from tenantflow.config.models import TenantConfig

ENCOUNTER_CLASSES = [
    "INPATIENT",
    "EMERGENCY",
    "AMBULATORY",
    "URGENTCARE",
    "WELLNESS",
    "VIRTUAL",
]

SPECIALTIES = [
    "Emergency Trauma",
    "Cardiology",
    "Internal Medicine",
    "Pediatrics",
    "Oncology",
    "Orthopedic Surgery",
    "Critical Care",
    "Neurology",
]


def generate_synthetic_tenant_inputs(
    tenant_cfg: TenantConfig,
    target_dir: Path,
    num_encounters: int = 1200,
    seed: int = 2026,
) -> tuple[Path, Path]:
    """
    Generate deterministic CSV inputs for a hospital tenant:
      - `encounters_raw.csv`: clinical encounters with realistic Zipf/hotspot provider skew
        and a controlled malformed row fraction strictly below `null_threshold_pct`
        (so quarantine routing is exercised without tripping the circuit breaker).
      - `providers_dim.csv`: hospital provider directory for downstream salted skew-joins.
    Returns `(encounters_csv_path, providers_csv_path)`.
    """
    target_dir.mkdir(parents=True, exist_ok=True)
    encounters_csv = target_dir / "encounters_raw.csv"
    providers_csv = target_dir / "providers_dim.csv"

    rng = random.Random(f"{seed}:{tenant_cfg.tenant_id}")
    num_providers = 40
    hot_providers = [f"PROV-{tenant_cfg.tenant_id[:11].upper()}-001", f"PROV-{tenant_cfg.tenant_id[:11].upper()}-002"]
    cold_providers = [
        f"PROV-{tenant_cfg.tenant_id[:11].upper()}-{idx:03d}"
        for idx in range(3, num_providers + 1)
    ]
    all_providers = hot_providers + cold_providers

    with providers_csv.open("w", newline="", encoding="utf-8") as pf:
        writer = csv.writer(pf)
        writer.writerow(["provider_id", "specialty", "department", "facility_tier"])
        for idx, pid in enumerate(all_providers):
            specialty = SPECIALTIES[idx % len(SPECIALTIES)]
            dept = f"{specialty} Dept"
            ftier = "TRAUMA_HUB" if pid in hot_providers else "REGIONAL_CLINIC"
            writer.writerow([pid, specialty, dept, ftier])

    # Keep malformed records > 0 (when quarantine enabled & threshold >= 0.002) and <= 50% of null_threshold_pct
    threshold = tenant_cfg.dq_gates.null_threshold_pct
    target_bad_rows = max(1, int(num_encounters * min(threshold * 0.4, 0.005))) if threshold >= 0.002 else 0
    bad_indices = set(rng.sample(range(num_encounters), k=min(target_bad_rows, num_encounters)))

    base_date = date(2026, 1, 15)
    hotspot_share = tenant_cfg.resource_config.hotspot_provider_share

    with encounters_csv.open("w", newline="", encoding="utf-8") as ef:
        writer = csv.writer(ef)
        writer.writerow([
            "encounter_id",
            "patient_id",
            "provider_id",
            "encounter_class",
            "start_time",
            "total_claim_cost",
        ])
        for i in range(num_encounters):
            enc_id = f"ENC-{i + 1:06d}"
            pat_id = f"PAT-{(i % 350) + 1:05d}"
            if rng.random() < hotspot_share:
                prov_id = hot_providers[0] if rng.random() < 0.7 else hot_providers[1]
            else:
                prov_id = rng.choice(cold_providers)

            enc_class = ENCOUNTER_CLASSES[i % len(ENCOUNTER_CLASSES)]
            enc_date = (base_date + timedelta(days=i % 90)).isoformat()
            base_cost = {
                "INPATIENT": 14800.0,
                "EMERGENCY": 4200.0,
                "URGENTCARE": 680.0,
                "AMBULATORY": 410.0,
                "WELLNESS": 240.0,
                "VIRTUAL": 135.0,
            }[enc_class]
            cost = round(base_cost + rng.uniform(15.0, 950.0), 2)

            if i in bad_indices:
                # Inject realistic EHR missing patient_id or missing encounter_id
                if i % 2 == 0:
                    pat_id = ""
                else:
                    enc_id = ""

            writer.writerow([enc_id, pat_id, prov_id, enc_class, enc_date, f"{cost:.2f}"])

    return encounters_csv, providers_csv
