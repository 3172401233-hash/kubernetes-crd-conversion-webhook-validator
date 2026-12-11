"""Acceptance gates and CI-friendly report generation."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .config import DEFAULT_LIMITS
from .scenarios import (
    run_campaign,
    run_canonical_scenario,
    run_concurrency,
    run_memory_pressure,
    run_naive,
    run_version_toggle_scenario,
)


def _gate(
    gates: list[dict[str, Any]],
    gate_id: str,
    name: str,
    passed: bool,
    expected: Any,
    observed: Any,
) -> None:
    gates.append(
        {
            "id": gate_id,
            "name": name,
            "passed": bool(passed),
            "expected": expected,
            "observed": observed,
        }
    )


def _check_map(canonical: dict[str, Any]) -> dict[str, bool]:
    return {check["name"]: bool(check["passed"]) for check in canonical.get("checks", [])}


def _within_bounds(stats: dict[str, Any]) -> bool:
    if stats.get("entries", 0) > stats.get("max_entries", 10**12):
        return False
    if stats.get("used_bytes", 0) > stats.get("max_bytes", 10**12) and stats.get("max_bytes"):
        return False
    return True


def run_acceptance(
    artifacts_dir: str | Path = "artifacts",
    *,
    seed: int = DEFAULT_LIMITS.seed,
    load: int | None = None,
) -> dict[str, Any]:
    artifacts_path = Path(artifacts_dir)
    artifacts_path.mkdir(parents=True, exist_ok=True)
    load = load or DEFAULT_LIMITS.campaign_load

    canonical = run_canonical_scenario()
    naive = run_naive()
    toggle = run_version_toggle_scenario()
    campaign = run_campaign(load=load, seed=seed)
    concurrency = run_concurrency()
    pressure = run_memory_pressure()
    checks = _check_map(canonical)
    gates: list[dict[str, Any]] = []

    _gate(gates, "canonical-all-checks", "Canonical safe scenario passes every embedded check", canonical["ok"], True, canonical["summary"])
    preservation_names = [
        "default-replicas-materialized-and-retained",
        "default-zone-materialized-and-retained",
        "explicit-nullable-preserved",
        "unknown-field-preserved",
        "status-subresource-preserved",
        "beta-rename-replicas-roundtrip",
        "beta-rename-timeout-roundtrip",
        "beta-rename-status-roundtrip",
        "v1-explicit-null-survives",
    ]
    _gate(
        gates,
        "roundtrip-preserves-semantics",
        "Defaults, nullable values, status and unknown fields survive all version round-trips",
        all(checks.get(name) for name in preservation_names) and all(
            checks.get(name) for name in checks if name.startswith("roundtrip-") and name.endswith("semantic")
        ),
        "all preservation and semantic round-trip checks pass",
        {name: checks.get(name) for name in preservation_names},
    )
    _gate(
        gates,
        "write-read-matrix",
        "Every written version reads back through the same canonical schema",
        all(checks.get(name) for name in checks if name.startswith("write-read-"))
        and checks.get("all-written-versions-read-as-canonical-v1-type", False),
        "12 write/read comparisons plus canonical type check",
        canonical["write_matrix"],
    )
    _gate(
        gates,
        "pagination-snapshot",
        "Pagination covers all objects once with one schema and pinned resourceVersion",
        checks.get("pagination-covers-each-object-once", False)
        and checks.get("pagination-pages-use-one-schema", False)
        and checks.get("pagination-pages-pin-one-resource-version", False),
        {"items": 12, "pages": 3, "same_rv": True},
        canonical["pagination"],
    )
    _gate(
        gates,
        "watch-order-and-cas",
        "Watch events are ordered by monotonic RV and stale CAS writes are rejected",
        checks.get("watch-delivers-five-ordered-events", False)
        and checks.get("watch-events-use-requested-schema", False)
        and checks.get("stale-resource-version-rejected", False)
        and checks.get("failed-cas-write-does-not-advance-rv", False)
        and checks.get("failed-cas-write-does-not-mutate-object", False)
        and checks.get("current-rv-cas-update-succeeds", False)
        and checks.get("successful-cas-update-emits-modified-event", False),
        "5 ordered events; stale RV rejected; current CAS accepted",
        canonical["watch_cas"],
    )
    rotation = canonical["convergence"]["rotation"]
    cache_convergence = canonical["convergence"]["cache_convergence"]
    _gate(
        gates,
        "cert-rotation-convergence-2s",
        "Certificate and webhook cache rotation converges within 2000 logical ms",
        rotation["converged"] and rotation["elapsed_ms"] <= DEFAULT_LIMITS.convergence_deadline_ms,
        {"converged": True, "max_elapsed_ms": 2000},
        {"elapsed_ms": rotation["elapsed_ms"], "deadline_ms": rotation["deadline_ms"]},
    )
    _gate(
        gates,
        "schema-cache-convergence-2s",
        "Schema epoch propagation converges within 2000 logical ms",
        cache_convergence["converged"] and cache_convergence["elapsed_ms"] <= DEFAULT_LIMITS.convergence_deadline_ms,
        {"converged": True, "max_elapsed_ms": 2000},
        {"elapsed_ms": cache_convergence["elapsed_ms"], "deadline_ms": cache_convergence["deadline_ms"]},
    )
    migration = canonical["convergence"]["migration"]
    _gate(
        gates,
        "storage-migration-atomic-complete",
        "All stored records migrate to the new storage version with zero failures",
        migration["status"] == "COMPLETE" and migration["failed"] == 0 and migration["migrated"] == migration["total"],
        {"status": "COMPLETE", "failed": 0},
        {"total": migration["total"], "migrated": migration["migrated"], "failed": migration["failed"]},
    )
    _gate(
        gates,
        "post-migration-read-consistency",
        "Direct/list reads after migration return one schema and count matches storage",
        checks.get("post-migration-list-count-matches-storage", False)
        and checks.get("post-migration-list-all-v1-schema", False)
        and checks.get("remaining-served-beta-list-still-converges", False),
        "count equals storage and all items use requested schema",
        canonical["convergence"],
    )
    _gate(
        gates,
        "unaffected-crd-isolated",
        "The unrelated Backup CRD keeps working and its untouched object signature is stable",
        checks.get("unaffected-backup-object-unchanged-during-crd-chaos", False)
        and checks.get("unaffected-crd-still-reads-and-writes", False),
        "backup-b unchanged; Backup list has 3 objects",
        canonical["unaffected"],
    )

    fault_names = {
        "atomic_batch": "Atomic batch failure leaves no partial objects",
        "webhook_outage": "Webhook outage fails explicitly without persistence",
        "certificate_failure": "Untrusted/expired certificate fails closed",
        "stale_routing": "Stale replica result is rejected and a current replica completes",
    }
    for fault_id, description in fault_names.items():
        report = canonical["faults"][fault_id]
        _gate(gates, f"safe-fault-{fault_id}", description, report["ok"], True, report)

    _gate(
        gates,
        "simultaneous-served-version-toggle",
        "Simultaneous served-version start/stop and certificate rotation fail closed for removed versions",
        toggle["ok"],
        True,
        toggle["summary"],
    )

    violations = naive["violations"]
    naive_expectations = {
        "naive-default-loss": ("default_loss", 1),
        "naive-nullable-loss": ("nullable_loss", 1),
        "naive-status-loss": ("status_loss", 1),
        "naive-unknown-loss": ("unknown_field_loss", 1),
        "naive-replica-divergence": ("replica_type_divergence", 6),
        "naive-mixed-pagination": ("mixed_schema_pages", 3),
        "naive-partial-persistence": ("partial_persisted_batches", 1),
        "naive-rv-regression": ("resource_version_regressions", 1),
        "naive-watch-flap": ("watch_schema_flaps", 2),
        "naive-stale-overwrite": ("stale_replica_overwrites", 1),
    }
    for gate_id, (key, minimum) in naive_expectations.items():
        _gate(gates, gate_id, f"Naive negative control reproduces {key}", violations[key] >= minimum, f">= {minimum}", violations[key])
    _gate(
        gates,
        "naive-partial-object-count",
        "Naive batch leaves exactly the objects persisted before conversion failure",
        violations["objects_persisted_after_failure"] == 2,
        2,
        violations["objects_persisted_after_failure"],
    )

    _gate(
        gates,
        "conversion-write-slo-99_9",
        "Valid deterministic campaign write success rate is at least 99.9%",
        campaign["passes_slo"] and campaign["success_rate"] >= DEFAULT_LIMITS.valid_success_threshold,
        {"rate": 0.999, "final_failures": 0},
        {"rate": campaign["success_rate"], "successful": campaign["successful_writes"], "load": campaign["load"], "final_failures": campaign["final_failures"]},
    )
    _gate(
        gates,
        "campaign-read-convergence",
        "Every campaign object is listed with the canonical schema and zero bad types",
        campaign["listed_objects"] == campaign["load"] and campaign["read_schema_bad"] == 0,
        {"listed": load, "bad": 0},
        {"listed": campaign["listed_objects"], "bad": campaign["read_schema_bad"]},
    )
    _gate(
        gates,
        "campaign-fault-retry-recovery",
        "Injected replica/certificate/cache/outage faults are bounded and recovered",
        sum(campaign["fault_injections"].values()) > 0 and campaign["retry_requests"] >= 1 and campaign["final_failures"] == 0,
        "faults injected; transient failures are retried and all valid writes final succeed",
        {"faults": campaign["fault_injections"], "retries": campaign["retry_requests"]},
    )
    _gate(
        gates,
        "concurrent-write-rv-uniqueness",
        "200 concurrent writes receive unique monotonic resource versions",
        concurrency["ok"],
        {"accepted": 200, "unique_rv": 200},
        concurrency,
    )
    _gate(
        gates,
        "memory-pressure-caps",
        "Failed objects, cursors, watchers and watch queues enforce fixed caps",
        pressure["ok"],
        "all pressure probes pass",
        {key: pressure[key] for key in ("failed_objects", "list_cursors", "watchers", "watch_overflow")},
    )
    campaign_memory = campaign["memory"]
    memory_bounds_ok = all(
        _within_bounds(campaign_memory[section])
        for section in ("failed_objects", "list_cursors", "server_events")
    )
    memory_bounds_ok = memory_bounds_ok and _within_bounds(campaign_memory["conversion_router"]["inflight"])
    memory_bounds_ok = memory_bounds_ok and _within_bounds(campaign_memory["conversion_router"]["attempt_ring"])
    memory_bounds_ok = memory_bounds_ok and _within_bounds(campaign_memory["conversion_router"]["version_cache"])
    _gate(
        gates,
        "all-bounded-structures-within-budgets",
        "Conversion requests, version cache, failed objects, cursors and rings stay within budgets",
        memory_bounds_ok,
        "entries and bytes within configured limits",
        {
            "version_cache": campaign_memory["conversion_router"]["version_cache"],
            "inflight": campaign_memory["conversion_router"]["inflight"],
            "attempt_ring": campaign_memory["conversion_router"]["attempt_ring"],
            "failed_objects": campaign_memory["failed_objects"],
            "list_cursors": campaign_memory["list_cursors"],
        },
    )

    failed_gates = [gate for gate in gates if not gate["passed"]]
    verdict = "PASS" if not failed_gates else "FAIL"
    summary = {
        "validator": "kubernetes-crd-conversion-webhook-validator",
        "version": "1.0.0",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "seed": seed,
        "verdict": verdict,
        "summary": {
            "total_gates": len(gates),
            "passed_gates": len(gates) - len(failed_gates),
            "failed_gates": len(failed_gates),
            "canonical_checks": canonical["summary"],
            "naive_total_violations": naive["total_violations"],
            "campaign_success_rate": campaign["success_rate"],
            "campaign_load": campaign["load"],
            "concurrent_accepted": concurrency["accepted"],
            "memory_pressure_passed": pressure["ok"],
        },
        "failed_gates": [gate["id"] for gate in failed_gates],
        "report_path": str(artifacts_path / "crd-conversion-report.json"),
    }
    report = {
        "summary": summary,
        "gates": gates,
        "scenarios": {
            "canonical": canonical,
            "naive": naive,
            "version_toggle": toggle,
            "campaign": campaign,
            "concurrency": concurrency,
            "pressure": pressure,
        },
    }
    (artifacts_path / "crd-conversion-report.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2, default=str), encoding="utf-8"
    )
    (artifacts_path / "acceptance-summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    return summary
