"""Deterministic end-to-end scenarios and quantitative campaigns."""

from __future__ import annotations

import json
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any, Callable

from .clock import LogicalClock
from .config import DEFAULT_LIMITS, ResourceLimits
from .errors import (
    CapacityExceededError,
    ConversionWebhookUnavailableError,
    CRDConversionError,
    CertificateError,
    SchemaConflictError,
    StaleResourceVersionError,
    WatchOverflowError,
    VersionNotServedError,
)
from .naive import run_naive_scenario
from .schema import default_registry, widget_crd
from .server import CRDAPIServer
from .webhook import CertificateBundle

WIDGET_CRD = "widgets.example.com"
BACKUP_CRD = "backups.ops.example.com"


def canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)


@dataclass
class CheckRecorder:
    checks: list[dict[str, Any]] = field(default_factory=list)
    violations: list[str] = field(default_factory=list)

    def add(self, name: str, passed: bool, **details: Any) -> bool:
        self.checks.append({"name": name, "passed": bool(passed), "details": details})
        if not passed:
            self.violations.append(name)
        return bool(passed)

    def summary(self) -> dict[str, Any]:
        passed = sum(1 for check in self.checks if check["passed"])
        return {"total": len(self.checks), "passed": passed, "failed": len(self.checks) - passed, "violations": self.violations}


def build_safe_server(limits: ResourceLimits | None = None, *, install_webhooks: bool = True) -> CRDAPIServer:
    server = CRDAPIServer(default_registry(), limits or DEFAULT_LIMITS, LogicalClock(0))
    if install_webhooks:
        server.install_default_webhooks()
    return server


def widget_object(version: str, name: str, index: int = 0, namespace: str = "default") -> dict[str, Any]:
    metadata = {"name": name, "namespace": namespace, "uid": f"uid-{version}-{name}"}
    if version == "v1alpha1":
        return {
            "apiVersion": "example.com/v1alpha1",
            "kind": "Widget",
            "metadata": metadata,
            "spec": {
                "replicas": index + 1,
                "desc": f"alpha-{name}",
                "enabled": index % 2 == 0,
                "zone": f"alpha-zone-{index % 3}",
                "note": None if index % 2 == 0 else f"note-{index}",
                "tags": [f"t{index % 4}", "prod"],
                "config": {"timeoutSeconds": 10 + index, "retries": index % 5},
                "x-unknown": {"kept": [index, {"nested": True}]},
            },
            "status": {"phase": "Running" if index % 2 == 0 else "Pending", "ready": index % 2 == 0, "status-extra": name},
        }
    if version == "v1beta1":
        return {
            "apiVersion": "example.com/v1beta1",
            "kind": "Widget",
            "metadata": metadata,
            "spec": {
                "replicaCount": index + 1,
                "description": f"beta-{name}",
                "enabled": True,
                "zone": f"beta-zone-{index % 3}",
                "note": f"beta-note-{index}",
                "tags": ["beta"],
                "config": {"timeout": 20 + index, "retries": 2},
            },
            "status": {"state": "Succeeded" if index % 2 else "Running", "ready": True},
        }
    return {
        "apiVersion": "example.com/v1",
        "kind": "Widget",
        "metadata": metadata,
        "spec": {
            "replicas": index + 1,
            "description": f"v1-{name}",
            "enabled": True,
            "zone": f"v1-zone-{index % 3}",
            "note": None if index % 3 == 0 else f"v1-note-{index}",
            "tags": ["v1", f"t{index % 4}"],
            "config": {"timeoutSeconds": 30 + index, "retries": 3},
        },
        "status": {"phase": "Active", "observedReplicas": index + 1, "ready": True},
    }


def backup_object(name: str, index: int = 0, namespace: str = "ops") -> dict[str, Any]:
    return {
        "apiVersion": "ops.example.com/v1",
        "kind": "Backup",
        "metadata": {"name": name, "namespace": namespace, "uid": f"uid-backup-{name}"},
        "spec": {"sourceBucket": f"bucket-{index}", "prefix": f"backups/{name}/", "encrypted": True},
        "status": {"lastBackupTime": f"2026-12-12T00:{index:02d}:00Z", "backupCount": index},
    }


def _roundtrip_checks(server: CRDAPIServer, checks: CheckRecorder) -> dict[str, Any]:
    registry = server.registry
    crd = registry.get(WIDGET_CRD)
    cases = [
        (
            "v1alpha1-missing-defaults",
            "v1alpha1",
            {
                "apiVersion": "example.com/v1alpha1",
                "kind": "Widget",
                "metadata": {"name": "rt-alpha-default", "namespace": "roundtrip"},
                "spec": {"note": None, "tags": ["prod"], "config": {"timeoutSeconds": 12}, "x-unknown": {"keep": True}},
                "status": {"phase": "Running", "ready": True, "status-unknown": {"preserve": True}},
            },
        ),
        (
            "v1beta1-renames",
            "v1beta1",
            widget_object("v1beta1", "rt-beta", 2, "roundtrip"),
        ),
        ("v1-nullable", "v1", widget_object("v1", "rt-v1", 3, "roundtrip")),
    ]
    results: list[dict[str, Any]] = []
    for label, version, obj in cases:
        to_hub = registry.convert(WIDGET_CRD, obj, version, crd.hub_version)
        back = registry.convert(WIDGET_CRD, to_hub.object, crd.hub_version, version)
        original_hub = registry.convert(WIDGET_CRD, obj, version, crd.hub_version).object
        back_hub = registry.convert(WIDGET_CRD, back.object, version, crd.hub_version).object
        semantically_equal = original_hub == back_hub
        checks.add(f"roundtrip-{label}-semantic", semantically_equal, original=original_hub, returned=back_hub)
        results.append({"label": label, "semantic_equal": semantically_equal, "to_hub": to_hub.object, "back": back.object})

    alpha_back = results[0]["back"]
    checks.add("default-replicas-materialized-and-retained", alpha_back["spec"]["replicas"] == 1, value=alpha_back["spec"]["replicas"])
    checks.add("default-zone-materialized-and-retained", alpha_back["spec"]["zone"] == "alpha-default", value=alpha_back["spec"]["zone"])
    checks.add("explicit-nullable-preserved", "note" in alpha_back["spec"] and alpha_back["spec"]["note"] is None)
    checks.add("unknown-field-preserved", alpha_back["spec"]["x-unknown"] == {"keep": True})
    checks.add("status-subresource-preserved", alpha_back["status"]["phase"] == "Running" and alpha_back["status"]["status-unknown"] == {"preserve": True})

    beta_back = results[1]["back"]
    checks.add("beta-rename-replicas-roundtrip", beta_back["spec"]["replicaCount"] == 3, value=beta_back["spec"]["replicaCount"])
    checks.add("beta-rename-timeout-roundtrip", beta_back["spec"]["config"]["timeout"] == 22)
    checks.add("beta-rename-status-roundtrip", beta_back["status"]["state"] == "Running")
    hub_beta = results[1]["to_hub"]["spec"]
    checks.add("beta-to-hub-mappings", hub_beta["replicas"] == 3 and hub_beta["config"]["timeoutSeconds"] == 22 and results[1]["to_hub"]["status"]["phase"] == "Running")

    v1_back = results[2]["back"]
    checks.add("v1-explicit-null-survives", v1_back["spec"]["note"] is None)
    return {"cases": len(cases), "results": results}


def _write_and_read_matrix(server: CRDAPIServer, checks: CheckRecorder) -> dict[str, Any]:
    written: list[dict[str, Any]] = []
    for index in range(6):
        obj = widget_object("v1alpha1", f"wa-{index:02d}", index, "writes")
        result = server.write_object(WIDGET_CRD, obj, requested_version="v1alpha1")
        got = server.get(WIDGET_CRD, obj["metadata"]["name"], "writes", "v1alpha1")
        checks.add(f"write-read-alpha-{index}", got == result.object)
        written.append({"version": "v1alpha1", "name": obj["metadata"]["name"], "rv": result.resource_version})

    for index in range(4):
        obj = widget_object("v1beta1", f"wb-{index:02d}", index, "writes")
        result = server.write_object(WIDGET_CRD, obj, requested_version="v1beta1")
        got = server.get(WIDGET_CRD, obj["metadata"]["name"], "writes", "v1beta1")
        checks.add(f"write-read-beta-{index}", got == result.object)
        written.append({"version": "v1beta1", "name": obj["metadata"]["name"], "rv": result.resource_version})

    for index in range(2):
        obj = widget_object("v1", f"wv-{index:02d}", index, "writes")
        result = server.write_object(WIDGET_CRD, obj, requested_version="v1")
        got = server.get(WIDGET_CRD, obj["metadata"]["name"], "writes", "v1")
        checks.add(f"write-read-v1-{index}", got == result.object)
        written.append({"version": "v1", "name": obj["metadata"]["name"], "rv": result.resource_version})

    type_failures = []
    for item in written:
        got_v1 = server.get(WIDGET_CRD, item["name"], "writes", "v1")
        if got_v1["apiVersion"] != "example.com/v1" or not isinstance(got_v1["spec"]["replicas"], int):
            type_failures.append(item)
    checks.add("all-written-versions-read-as-canonical-v1-type", not type_failures, failures=type_failures)
    return {"written": written, "type_failures": type_failures}


def _pagination_checks(server: CRDAPIServer, checks: CheckRecorder) -> dict[str, Any]:
    expected_names = [f"page-{index:02d}" for index in range(12)]
    for index, name in enumerate(expected_names):
        server.write_object(WIDGET_CRD, widget_object("v1", name, index, "pagination"), requested_version="v1")

    pages: list[list[dict[str, Any]]] = []
    page_rvs: list[str] = []
    token: str | None = None
    while True:
        result = server.list(WIDGET_CRD, version="v1", namespace="pagination", limit=4, continue_token=token)
        pages.append(result.items)
        page_rvs.append(result.resource_version)
        token = result.continue_token
        if token is None:
            break
    collected = [item["metadata"]["name"] for page in pages for item in page]
    schema_bad = [
        item["metadata"]["name"]
        for page in pages for item in page
        if item["apiVersion"] != "example.com/v1" or not isinstance(item["spec"].get("replicas"), int)
    ]
    checks.add("pagination-covers-each-object-once", collected == expected_names, collected=collected)
    checks.add("pagination-pages-use-one-schema", not schema_bad, bad=schema_bad)
    checks.add("pagination-pages-pin-one-resource-version", len(set(page_rvs)) == 1, page_rvs=page_rvs)
    return {"pages": len(pages), "items": len(collected), "resource_versions": page_rvs}


def _watch_and_cas_checks(server: CRDAPIServer, checks: CheckRecorder) -> dict[str, Any]:
    watch_id = server.watch(WIDGET_CRD, version="v1")
    write_rvs: list[int] = []
    for index in range(5):
        result = server.write_object(WIDGET_CRD, widget_object("v1", f"watch-{index}", index, "watch"), requested_version="v1")
        write_rvs.append(int(result.resource_version))
    events = server.poll_watch(watch_id, max_events=20)
    event_rvs = [int(event["resourceVersion"]) for event in events]
    checks.add("watch-delivers-five-ordered-events", len(events) == 5 and event_rvs == write_rvs, event_rvs=event_rvs, write_rvs=write_rvs)
    checks.add("watch-events-use-requested-schema", all(event["object"]["apiVersion"] == "example.com/v1" and isinstance(event["object"]["spec"]["replicas"], int) for event in events))

    cas = server.write_object(WIDGET_CRD, widget_object("v1", "cas-object", 1, "cas"), requested_version="v1")
    current_rv = int(cas.resource_version)
    rv_before = server.storage.current_resource_version
    stale_obj = widget_object("v1", "cas-object", 99, "cas")
    stale_rejected = False
    try:
        server.write_object(WIDGET_CRD, stale_obj, requested_version="v1", expected_rv=current_rv - 1)
    except StaleResourceVersionError:
        stale_rejected = True
    rv_after_failed = server.storage.current_resource_version
    unchanged = server.get(WIDGET_CRD, "cas-object", "cas", "v1")
    checks.add("stale-resource-version-rejected", stale_rejected)
    checks.add("failed-cas-write-does-not-advance-rv", rv_after_failed == rv_before, before=rv_before, after=rv_after_failed)
    checks.add("failed-cas-write-does-not-mutate-object", unchanged["spec"]["replicas"] == 2)

    updated = widget_object("v1", "cas-object", 7, "cas")
    ok_result = server.write_object(WIDGET_CRD, updated, requested_version="v1", expected_rv=current_rv)
    checks.add("current-rv-cas-update-succeeds", int(ok_result.resource_version) == current_rv + 1)
    more_events = server.poll_watch(watch_id, max_events=10)
    checks.add("successful-cas-update-emits-modified-event", any(event["type"] == "MODIFIED" and int(event["resourceVersion"]) == current_rv + 1 for event in more_events), events=more_events)
    server.close_watch(watch_id)
    return {"watch_events": len(events), "cas_rv": current_rv, "updated_rv": ok_result.resource_version}


def _convergence_and_migration(server: CRDAPIServer, checks: CheckRecorder) -> dict[str, Any]:
    crd_id = WIDGET_CRD
    updated = widget_crd(v1_served=True, alpha_served=False, beta_served=True, storage_version="v1beta1")
    epoch = server.update_crd(updated)

    new_cert = CertificateBundle(
        certificate_id="cert-rotation-new",
        fingerprint="sha256:rotation-new-cert",
        serial="serial-rotation-new",
        activated_at_ms=0,
        expires_at_ms=10_000_000,
        subject="cn=crd-conversion-webhook-rotated",
    )
    server.trust_store.trust(new_cert)
    server.fleet.schedule_rotation(
        {replica.replica_id: new_cert for replica in server.fleet.replicas},
        epoch,
        start_ms=server.now_ms(),
        stagger_ms=250,
    )
    rotation = server.wait_for_convergence(crd_id, deadline_ms=2000, tick_ms=250)
    checks.add("cert-and-cache-rotation-converges-within-2s", rotation["converged"] and rotation["elapsed_ms"] <= 2000, **{k: rotation[k] for k in ("converged", "elapsed_ms", "deadline_ms")})
    checks.add("all-replicas-present-new-cert", all(replica.certificate.fingerprint == new_cert.fingerprint for replica in server.fleet.replicas))

    storage_crd = widget_crd(v1_served=True, alpha_served=False, beta_served=True, storage_version="v1")
    storage_epoch = server.update_crd(storage_crd)
    for index, replica in enumerate(server.fleet.replicas):
        replica.pending_schema_epoch = storage_epoch
        replica.cache_refresh_at_ms = server.now_ms() + index * 250
    cache_convergence = server.wait_for_convergence(crd_id, deadline_ms=2000, tick_ms=250)
    checks.add("schema-cache-reconverges-within-2s", cache_convergence["converged"] and cache_convergence["elapsed_ms"] <= 2000, elapsed_ms=cache_convergence["elapsed_ms"])

    migration = server.migrate_storage(crd_id, "v1")
    checks.add("storage-migration-completes-without-failed-objects", migration["status"] == "COMPLETE" and migration["failed"] == 0, report=migration)

    all_v1 = server.list(crd_id, version="v1", limit=1000)
    checks.add("post-migration-list-count-matches-storage", all_v1.total == server.storage.count(crd_id), list_total=all_v1.total, storage_count=server.storage.count(crd_id))
    checks.add("post-migration-list-all-v1-schema", all(item["apiVersion"] == "example.com/v1" and isinstance(item["spec"]["replicas"], int) for item in all_v1.items))
    beta_list = server.list(crd_id, version="v1beta1", limit=1000)
    checks.add("remaining-served-beta-list-still-converges", all(item["apiVersion"] == "example.com/v1beta1" and isinstance(item["spec"]["replicaCount"], int) for item in beta_list.items))
    return {"rotation": rotation, "cache_convergence": cache_convergence, "migration": migration}


def _unaffected_crd_checks(server: CRDAPIServer, checks: CheckRecorder) -> dict[str, Any]:
    server.write_object(BACKUP_CRD, backup_object("backup-a", 0), requested_version="v1")
    server.write_object(BACKUP_CRD, backup_object("backup-b", 1), requested_version="v1")
    before = {
        name: canonical_json(server.get(BACKUP_CRD, name, "ops", "v1"))
        for name in ("backup-a", "backup-b")
    }

    updated_a = backup_object("backup-a", 2)
    current = server.get(BACKUP_CRD, "backup-a", "ops", "v1")
    write_result = server.write_object(
        BACKUP_CRD, updated_a, requested_version="v1", expected_rv=current["metadata"]["resourceVersion"]
    )
    server.write_object(BACKUP_CRD, backup_object("backup-c", 2), requested_version="v1")
    after_b = canonical_json(server.get(BACKUP_CRD, "backup-b", "ops", "v1"))
    backups = server.list(BACKUP_CRD, version="v1", namespace="ops")
    checks.add("unaffected-backup-object-unchanged-during-crd-chaos", before["backup-b"] == after_b)
    checks.add("unaffected-crd-still-reads-and-writes", backups.total == 3 and int(write_result.resource_version) > int(current["metadata"]["resourceVersion"]), total=backups.total)
    return {"backup_count": backups.total, "unchanged": ["backup-b"]}


def run_atomic_failure_scenario() -> dict[str, Any]:
    checks = CheckRecorder()
    server = build_safe_server(ResourceLimits(max_batch_objects=10))
    requests = [{"object": widget_object("v1", f"batch-{index}", index, "atomic")} for index in range(4)]
    requests[2]["object"]["spec"]["replicas"] = "not-an-integer"
    before = server.storage.count(WIDGET_CRD)
    rejected = False
    try:
        server.write_batch(WIDGET_CRD, requests, requested_version="v1")
    except SchemaConflictError:
        rejected = True
    after = server.storage.count(WIDGET_CRD)
    keys = [f"{WIDGET_CRD}/atomic/batch-{i}" for i in range(4)]
    persisted = [key for key in keys if server.storage.get_record(key) is not None]
    checks.add("invalid-batch-is-rejected", rejected)
    checks.add("batch-conversion-failure-leaves-no-persisted-object", before == after == 0 and not persisted, persisted=persisted)
    return {"name": "atomic_batch_failure", "ok": not checks.violations, **checks.summary(), "checks": checks.checks}


def run_webhook_failure_scenario() -> dict[str, Any]:
    checks = CheckRecorder()
    server = build_safe_server()
    for replica in server.fleet.replicas:
        replica.healthy = False
    obj = widget_object("v1", "webhook-down", 0, "fault")
    rejected = False
    try:
        server.write_object(WIDGET_CRD, obj, requested_version="v1")
    except ConversionWebhookUnavailableError:
        rejected = True
    checks.add("all-unhealthy-webhooks-fail-explicitly", rejected)
    checks.add("webhook-outage-does-not-persist", server.storage.count(WIDGET_CRD) == 0)

    for replica in server.fleet.replicas:
        replica.healthy = True
    result = server.write_object(WIDGET_CRD, widget_object("v1", "webhook-recovered", 1, "fault"), requested_version="v1")
    checks.add("webhook-recovery-restores-writes", bool(result.resource_version))
    return {"name": "webhook_outage", "ok": not checks.violations, **checks.summary(), "checks": checks.checks}


def run_certificate_failure_scenario() -> dict[str, Any]:
    checks = CheckRecorder()
    server = CRDAPIServer(default_registry(), DEFAULT_LIMITS, LogicalClock(0))
    bad_cert = CertificateBundle("cert-untrusted", "sha256:not-trusted", "serial-bad", 0, 10_000_000)
    from .webhook import WebhookReplica

    server.fleet.add(WebhookReplica("bad-cert-replica", bad_cert, schema_epoch=1))
    rejected = False
    try:
        server.write_object(WIDGET_CRD, widget_object("v1", "bad-cert", 0, "fault"), requested_version="v1")
    except CertificateError:
        rejected = True
    checks.add("untrusted-certificate-fails-closed", rejected)
    checks.add("certificate-failure-writes-nothing", server.storage.count(WIDGET_CRD) == 0)
    return {"name": "certificate_failure", "ok": not checks.violations, **checks.summary(), "checks": checks.checks}


def run_stale_replica_routing_scenario() -> dict[str, Any]:
    checks = CheckRecorder()
    server = build_safe_server()
    good_cert = server.fleet.replicas[0].certificate
    from .webhook import WebhookReplica

    stale = WebhookReplica("webhook-stale-cache", good_cert, schema_epoch=0)
    server.fleet.replicas.insert(0, stale)
    result = server.write_object(WIDGET_CRD, widget_object("v1", "stale-route", 0, "fault"), requested_version="v1")
    attempts = server.router.attempts
    codes = [item.get("code") for item in attempts if item.get("result") == "transient_failure"]
    checks.add("stale-replica-attempt-is-rejected", "STALE_WEBHOOK_SCHEMA_CACHE" in codes, codes=codes)
    checks.add("healthy-current-replica-completes-write", bool(result.resource_version))
    checks.add("stale-replica-result-does-not-overwrite", server.get(WIDGET_CRD, "stale-route", "fault", "v1")["spec"]["replicas"] == 1)
    return {"name": "stale_replica_routing", "ok": not checks.violations, **checks.summary(), "checks": checks.checks}


def run_version_toggle_scenario() -> dict[str, Any]:
    """Exercise simultaneous served-version changes and cert rotation."""

    checks = CheckRecorder()
    server = build_safe_server()
    crd_id = WIDGET_CRD

    initial = widget_crd(v1_served=False, alpha_served=True, beta_served=True, storage_version="v1beta1")
    initial_epoch = server.update_crd(initial)
    for replica in server.fleet.replicas:
        replica.refresh_schema(initial_epoch)

    server.write_object(crd_id, widget_object("v1alpha1", "toggle-alpha", 0, "toggle"), requested_version="v1alpha1")
    server.write_object(crd_id, widget_object("v1beta1", "toggle-beta", 1, "toggle"), requested_version="v1beta1")

    transition = widget_crd(v1_served=True, alpha_served=False, beta_served=True, storage_version="v1beta1")
    transition_epoch = server.update_crd(transition)
    rotated_cert = CertificateBundle(
        certificate_id="cert-toggle-rotation",
        fingerprint="sha256:toggle-rotation-cert",
        serial="serial-toggle-rotation",
        activated_at_ms=0,
        expires_at_ms=10_000_000,
        subject="cn=crd-conversion-toggle",
    )
    server.trust_store.trust(rotated_cert)
    server.fleet.schedule_rotation(
        {replica.replica_id: rotated_cert for replica in server.fleet.replicas},
        transition_epoch,
        start_ms=server.now_ms(),
        stagger_ms=100,
    )
    convergence = server.wait_for_convergence(crd_id, deadline_ms=2000, tick_ms=250)

    alpha_blocked = False
    try:
        server.write_object(
            crd_id,
            widget_object("v1alpha1", "toggle-alpha-again", 2, "toggle"),
            requested_version="v1alpha1",
        )
    except VersionNotServedError:
        alpha_blocked = True
    checks.add("alpha-stopped-in-simultaneous-toggle", alpha_blocked)

    v1_result = server.write_object(crd_id, widget_object("v1", "toggle-v1", 2, "toggle"), requested_version="v1")
    checks.add("v1-started-and-writable", bool(v1_result.resource_version))
    beta_read = server.get(crd_id, "toggle-beta", "toggle", "v1beta1")
    checks.add("beta-remains-served", beta_read["apiVersion"] == "example.com/v1beta1")
    v1_read = server.get(crd_id, "toggle-v1", "toggle", "v1")
    checks.add("new-v1-read-uses-canonical-type", v1_read["apiVersion"] == "example.com/v1" and v1_read["spec"]["replicas"] == 3)
    checks.add(
        "toggle-cert-convergence-within-2s",
        convergence["converged"] and convergence["elapsed_ms"] <= 2000,
        elapsed_ms=convergence["elapsed_ms"],
    )

    final = widget_crd(v1_served=True, alpha_served=False, beta_served=False, storage_version="v1")
    final_epoch = server.update_crd(final)
    for replica in server.fleet.replicas:
        replica.refresh_schema(final_epoch)

    beta_blocked = False
    try:
        server.get(crd_id, "toggle-beta", "toggle", "v1beta1")
    except VersionNotServedError:
        beta_blocked = True
    checks.add("beta-stopped-in-final-toggle", beta_blocked)
    v1_after = server.get(crd_id, "toggle-v1", "toggle", "v1")
    checks.add("v1-survives-final-version-toggle", v1_after["metadata"]["name"] == "toggle-v1")

    summary = checks.summary()
    return {
        "name": "simultaneous-version-toggle",
        "ok": not summary["violations"],
        "summary": summary,
        "checks": checks.checks,
        "convergence": {"elapsed_ms": convergence["elapsed_ms"], "converged": convergence["converged"]},
    }


def run_canonical_scenario() -> dict[str, Any]:
    checks = CheckRecorder()
    server = build_safe_server()
    roundtrip = _roundtrip_checks(server, checks)
    matrix = _write_and_read_matrix(server, checks)
    pagination = _pagination_checks(server, checks)
    watch_cas = _watch_and_cas_checks(server, checks)
    convergence = _convergence_and_migration(server, checks)
    unaffected = _unaffected_crd_checks(server, checks)
    faults = {
        "atomic_batch": run_atomic_failure_scenario(),
        "webhook_outage": run_webhook_failure_scenario(),
        "certificate_failure": run_certificate_failure_scenario(),
        "stale_routing": run_stale_replica_routing_scenario(),
    }
    for name, report in faults.items():
        checks.add(f"fault-{name}-passes", report["ok"], summary={k: report.get(k) for k in ("total", "passed", "failed")})

    summary = checks.summary()
    return {
        "name": "canonical-convergence",
        "ok": not summary["violations"],
        "summary": summary,
        "roundtrip": {"cases": roundtrip["cases"]},
        "write_matrix": {"written": len(matrix["written"]), "type_failures": matrix["type_failures"]},
        "pagination": pagination,
        "watch_cas": watch_cas,
        "convergence": convergence,
        "unaffected": unaffected,
        "faults": {name: {"ok": report["ok"], "summary": {k: report.get(k) for k in ("total", "passed", "failed")}} for name, report in faults.items()},
        "server_metrics": server.metrics,
        "memory": server.memory_stats(),
        "checks": checks.checks,
    }


def run_campaign(load: int | None = None, seed: int = 82292) -> dict[str, Any]:
    limits = ResourceLimits(seed=seed, campaign_load=load or DEFAULT_LIMITS.campaign_load)
    server = build_safe_server(limits)
    load = load or limits.campaign_load
    good_cert = server.fleet.replicas[0].certificate
    expired_cert = CertificateBundle("cert-expired", "sha256:expired-cert", "serial-expired", -10_000, -1, "cn=expired")
    server.trust_store.trust(expired_cert)

    successful = 0
    final_failures = 0
    retry_requests = 0
    fault_injections = {"unhealthy_replica": 0, "expired_cert": 0, "stale_cache": 0, "all_replicas_down": 0}

    for index in range(load):
        obj = widget_object("v1", f"camp-{index:05d}", index % 10, "campaign")
        attempt = 0
        while True:
            for replica in server.fleet.replicas:
                replica.healthy = True
                replica.certificate = good_cert
                replica.schema_epoch = 1

            if attempt == 0:
                replica_a = server.fleet.replicas[0]
                if index % 500 == 0:
                    for replica in server.fleet.replicas:
                        replica.healthy = False
                    fault_injections["all_replicas_down"] += 1
                elif index % 137 == 0:
                    replica_a.healthy = False
                    fault_injections["unhealthy_replica"] += 1
                elif index % 211 == 0:
                    replica_a.certificate = expired_cert
                    fault_injections["expired_cert"] += 1
                elif index % 307 == 0:
                    replica_a.schema_epoch = 0
                    fault_injections["stale_cache"] += 1

            try:
                server.write_object(WIDGET_CRD, obj, requested_version="v1", request_id=f"camp-{index}-{attempt}")
                successful += 1
                break
            except CRDConversionError:
                attempt += 1
                retry_requests += 1
                if attempt >= 3:
                    final_failures += 1
                    break

    listed = 0
    schema_bad = 0
    token: str | None = None
    while True:
        page = server.list(WIDGET_CRD, version="v1", namespace="campaign", limit=200, continue_token=token)
        listed += len(page.items)
        schema_bad += sum(1 for item in page.items if item["apiVersion"] != "example.com/v1" or not isinstance(item["spec"]["replicas"], int))
        token = page.continue_token
        if token is None:
            break

    success_rate = successful / load if load else 0.0
    return {
        "name": "slo-campaign",
        "seed": seed,
        "load": load,
        "successful_writes": successful,
        "final_failures": final_failures,
        "retry_requests": retry_requests,
        "success_rate": success_rate,
        "threshold": limits.valid_success_threshold,
        "passes_slo": success_rate >= limits.valid_success_threshold and final_failures == 0,
        "listed_objects": listed,
        "read_schema_bad": schema_bad,
        "fault_injections": fault_injections,
        "router_counters": server.router.counters,
        "memory": server.memory_stats(),
    }


def run_concurrency(threads: int = 8, per_thread: int = 25) -> dict[str, Any]:
    server = build_safe_server()
    crd_id = WIDGET_CRD

    def worker(thread_id: int) -> int:
        for index in range(per_thread):
            obj = widget_object("v1", f"conc-{thread_id:02d}-{index:03d}", index, "concurrency")
            server.write_object(crd_id, obj, requested_version="v1")
        return per_thread

    with ThreadPoolExecutor(max_workers=threads) as executor:
        list(executor.map(worker, range(threads)))

    records = server.storage.list_records(crd_id, "concurrency")
    rvs = [record.resource_version for record in records]
    return {
        "name": "concurrent-writes",
        "threads": threads,
        "per_thread": per_thread,
        "accepted": len(records),
        "unique_resource_versions": len(set(rvs)),
        "max_resource_version": max(rvs) if rvs else 0,
        "monotonic_range": min(rvs) == 1 and max(rvs) == threads * per_thread if rvs else False,
        "ok": len(records) == threads * per_thread and len(set(rvs)) == threads * per_thread and min(rvs) == 1,
    }


def run_memory_pressure() -> dict[str, Any]:
    limits = ResourceLimits(
        max_failed_objects=8,
        max_failed_object_bytes=1024 * 1024,
        max_list_cursors=4,
        max_list_cursor_bytes=1024 * 1024,
        max_watchers=4,
        max_pending_watch_events=16,
        max_pending_watch_bytes=1024 * 1024,
    )
    server = build_safe_server(limits)
    for index in range(20):
        server.write_object(WIDGET_CRD, widget_object("v1", f"pressure-{index:02d}", index, "pressure"), requested_version="v1")

    def always_fail(_record: Any) -> None:
        raise RuntimeError("injected migration conversion failure")

    server.migration_fault_hook = always_fail
    migration = server.migrate_storage(WIDGET_CRD, "v1")
    failed_len = len(server.failed_objects)
    failed_evicted = server.failed_objects.evicted

    for index in range(10):
        server.list(WIDGET_CRD, version="v1", namespace="pressure", limit=1)
    cursor_len = len(server.cursors)
    cursor_evicted = server.cursors.evicted

    watch_ids: list[str] = []
    watcher_cap_reached = False
    try:
        for _ in range(6):
            watch_ids.append(server.watch(WIDGET_CRD, version="v1"))
    except CapacityExceededError:
        watcher_cap_reached = True
    for watch_id in watch_ids:
        server.close_watch(watch_id)

    overflow_watch = server.watch(WIDGET_CRD, version="v1")
    for index in range(20):
        server.write_object(WIDGET_CRD, widget_object("v1", f"overflow-{index:02d}", index, "pressure"), requested_version="v1")
    overflow_detected = False
    try:
        server.poll_watch(overflow_watch)
    except WatchOverflowError:
        overflow_detected = True
    server.close_watch(overflow_watch)

    queue_stats = server.watch_hub.stats()["queues"]
    return {
        "name": "memory-pressure",
        "ok": (
            migration["failed"] == 20
            and failed_len <= limits.max_failed_objects
            and failed_evicted > 0
            and cursor_len <= limits.max_list_cursors
            and cursor_evicted > 0
            and watcher_cap_reached
            and overflow_detected
        ),
        "failed_objects": {"reported_failed": migration["failed"], "retained": failed_len, "max": limits.max_failed_objects, "evicted": failed_evicted},
        "list_cursors": {"retained": cursor_len, "max": limits.max_list_cursors, "evicted": cursor_evicted},
        "watchers": {"cap": limits.max_watchers, "cap_reached": watcher_cap_reached},
        "watch_overflow": overflow_detected,
        "watch_queues": queue_stats,
        "memory": server.memory_stats(),
    }


def run_naive() -> dict[str, Any]:
    return run_naive_scenario()


def run_all_scenarios(*, campaign_load: int | None = None, seed: int = 82292) -> dict[str, Any]:
    canonical = run_canonical_scenario()
    naive = run_naive()
    campaign = run_campaign(campaign_load, seed)
    concurrency = run_concurrency()
    pressure = run_memory_pressure()
    return {
        "canonical": canonical,
        "naive": naive,
        "campaign": campaign,
        "concurrency": concurrency,
        "pressure": pressure,
    }
