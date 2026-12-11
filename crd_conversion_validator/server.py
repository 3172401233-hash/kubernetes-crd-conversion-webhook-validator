"""Deterministic API-server facade over conversion, storage and watch."""

from __future__ import annotations

import base64
import json
import threading
import uuid
from copy import deepcopy
from dataclasses import dataclass, field
from typing import Any, Callable

from .bounded import BoundedLRU, BoundedMap, BoundedRing, json_size
from .clock import LogicalClock
from .config import DEFAULT_LIMITS, ResourceLimits
from .errors import (
    CRDConversionError,
    CapacityExceededError,
    CursorExpiredError,
    ObjectNotFoundError,
    VersionNotServedError,
    WatchOverflowError,
    WatchResyncRequiredError,
)
from .schema import CRDDefinition, SchemaRegistry, default_registry
from .storage import MemoryStorage, StoredObject
from .watch import WatchEvent, WatchHub
from .webhook import CertificateBundle, CertificateTrustStore, ConversionRouter, WebhookFleet, WebhookReplica


@dataclass
class ListResult:
    items: list[dict[str, Any]]
    continue_token: str | None
    resource_version: str
    total: int


@dataclass
class WriteResult:
    object: dict[str, Any]
    resource_version: str
    uid: str
    key: str
    crd_id: str
    requested_version: str
    storage_version: str
    conversion: dict[str, Any]


@dataclass
class ListCursor:
    cursor_id: str
    crd_id: str
    version: str
    resource_version: int
    schema_epoch: int
    records: list[StoredObject]
    index: int = 0
    created_at_ms: int = 0


def object_key(crd_id: str, metadata: dict[str, Any]) -> str:
    namespace = metadata.get("namespace") or "default"
    name = metadata.get("name")
    if not name:
        raise CRDConversionError("metadata.name is required")
    return f"{crd_id}/{namespace}/{name}"


def encode_cursor(payload: dict[str, Any]) -> str:
    raw = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def decode_cursor(token: str) -> dict[str, Any]:
    try:
        padded = token + "=" * (-len(token) % 4)
        raw = base64.urlsafe_b64decode(padded.encode("ascii"))
        value = json.loads(raw.decode("utf-8"))
        if not isinstance(value, dict) or "cursor_id" not in value:
            raise ValueError("bad cursor")
        return value
    except Exception as exc:
        raise CursorExpiredError("continue token is invalid or expired") from exc


class CRDAPIServer:
    def __init__(
        self,
        registry: SchemaRegistry | None = None,
        limits: ResourceLimits | None = None,
        clock: LogicalClock | None = None,
    ) -> None:
        self.registry = registry or default_registry()
        self.limits = limits or DEFAULT_LIMITS
        self.clock = clock or LogicalClock()
        self.storage = MemoryStorage()
        self.trust_store = CertificateTrustStore()
        self.fleet = WebhookFleet(self.registry, self.trust_store)
        self.router = ConversionRouter(self.registry, self.fleet, self.limits, clock=self.clock)
        self.watch_hub = WatchHub(self.limits)
        self.cursors = BoundedLRU(
            self.limits.max_list_cursors,
            self.limits.max_list_cursor_bytes,
            name="list-cursors",
        )
        self.failed_objects = BoundedMap(
            self.limits.max_failed_objects,
            self.limits.max_failed_object_bytes,
            name="failed-conversion-objects",
        )
        self.events = BoundedRing(
            self.limits.max_event_ring,
            self.limits.max_event_ring_bytes,
            name="server-events",
        )
        self.metrics: dict[str, int] = {
            "writes": 0,
            "write_failures": 0,
            "batch_writes": 0,
            "gets": 0,
            "lists": 0,
            "watch_polls": 0,
            "crd_updates": 0,
            "migrations": 0,
            "migration_failures": 0,
        }
        self.migration_reports: dict[str, dict[str, Any]] = {}
        self.migration_fault_hook: Callable[[StoredObject], None] | None = None
        self._lock = threading.RLock()

    def now_ms(self) -> int:
        return self.clock.now_ms

    def advance(self, delta_ms: int) -> int:
        now = self.clock.advance(delta_ms)
        self.fleet.advance(now)
        return now

    def install_default_webhooks(self, *, certificate_valid_until_ms: int = 10**12) -> WebhookFleet:
        old_cert = CertificateBundle(
            certificate_id="cert-default-old",
            fingerprint="sha256:default-webhook-old",
            serial="serial-default-old",
            activated_at_ms=0,
            expires_at_ms=certificate_valid_until_ms,
            subject="cn=conversion-webhook",
        )
        self.trust_store.trust(old_cert)
        for replica_id in ("webhook-a", "webhook-b"):
            self.fleet.add(
                WebhookReplica(
                    replica_id=replica_id,
                    certificate=old_cert,
                    schema_epoch=1,
                    healthy=True,
                )
            )
        return self.fleet

    def update_crd(self, crd: CRDDefinition) -> int:
        with self._lock:
            try:
                existing = self.registry.get(crd.id)
                epoch = existing.schema_epoch + 1
            except CRDConversionError:
                epoch = max(1, crd.schema_epoch)
            crd.schema_epoch = epoch
            self.registry.register(crd)
            self.watch_hub.invalidate_schema(crd.id)
            self.metrics["crd_updates"] += 1
            self.events.append(
                {
                    "type": "crd_updated",
                    "crd_id": crd.id,
                    "schema_epoch": epoch,
                    "served": crd.served_versions(),
                    "storage": crd.storage_version,
                    "at_ms": self.now_ms(),
                }
            )
            return epoch

    def _crd(self, crd_id: str) -> CRDDefinition:
        return self.registry.get(crd_id)

    def _requested_version(self, crd: CRDDefinition, obj: dict[str, Any], requested_version: str | None) -> str:
        if requested_version:
            version = requested_version
        else:
            api_version = obj.get("apiVersion", "")
            group, separator, version = api_version.partition("/")
            if separator and group == crd.group and version in crd.versions:
                return version
            version = crd.preferred_version()
        if version not in crd.versions:
            raise VersionNotServedError(
                f"version {version!r} is not declared for {crd.id}",
                details={"crd_id": crd.id, "version": version},
            )
        if version not in crd.served_versions():
            raise VersionNotServedError(
                f"version {version!r} is not served for {crd.id}",
                details={"crd_id": crd.id, "version": version, "served": crd.served_versions()},
            )
        return version

    def _read_convert(self, record: StoredObject, target_version: str) -> dict[str, Any]:
        outcome = self.router.convert(
            record.crd_id,
            record.object,
            record.encoding_version,
            target_version,
            verify_roundtrip=False,
        )
        return outcome.object

    def write_object(
        self,
        crd_id: str,
        obj: dict[str, Any],
        *,
        requested_version: str | None = None,
        expected_rv: Any = None,
        expected_uid: str | None = None,
        request_id: str | None = None,
    ) -> WriteResult:
        with self._lock:
            self.metrics["writes"] += 1
            try:
                crd = self._crd(crd_id)
                metadata = obj.get("metadata")
                if not isinstance(metadata, dict):
                    raise CRDConversionError("metadata must be an object")
                if json_size(obj) > self.limits.max_object_bytes:
                    raise CapacityExceededError(
                        "object exceeds fixed per-object byte budget",
                        details={"object_bytes": json_size(obj), "max_object_bytes": self.limits.max_object_bytes},
                    )
                key = object_key(crd_id, metadata)
                source_version = self._requested_version(crd, obj, requested_version)
                storage_version = crd.storage_version

                outcome = self.router.convert(
                    crd_id,
                    obj,
                    source_version,
                    storage_version,
                    request_id=request_id,
                    verify_roundtrip=True,
                )
                candidate = outcome.object
                record = self.storage.put(
                    key=key,
                    crd_id=crd_id,
                    namespace=metadata.get("namespace") or "default",
                    name=metadata["name"],
                    obj=candidate,
                    encoding_version=storage_version,
                    updated_at_ms=self.now_ms(),
                    expected_rv=expected_rv,
                    expected_uid=expected_uid,
                )
                self.watch_hub.publish(
                    WatchEvent(
                        event_type="ADDED" if record.resource_version == 1 or expected_rv in (None, 0, "0") else "MODIFIED",
                        resource_version=record.resource_version,
                        key=key,
                        crd_id=crd_id,
                        at_ms=self.now_ms(),
                        record=record,
                    )
                )
                response_object = outcome.roundtrip_object
                if response_object is None:
                    response_object = self.registry.convert(
                        crd_id, record.object, record.encoding_version, source_version
                    ).object
                else:
                    response_object = deepcopy(response_object)
                    response_metadata = response_object.setdefault("metadata", {})
                    response_metadata["uid"] = record.uid
                    response_metadata["namespace"] = record.namespace
                    response_metadata["name"] = record.name
                    response_metadata["resourceVersion"] = str(record.resource_version)
                self.events.append(
                    {
                        "type": "object_written",
                        "key": key,
                        "resource_version": record.resource_version,
                        "source_version": source_version,
                        "storage_version": storage_version,
                        "at_ms": self.now_ms(),
                    }
                )
                return WriteResult(
                    object=response_object,
                    resource_version=str(record.resource_version),
                    uid=record.uid,
                    key=key,
                    crd_id=crd_id,
                    requested_version=source_version,
                    storage_version=storage_version,
                    conversion=outcome.to_dict(),
                )
            except Exception:
                self.metrics["write_failures"] += 1
                raise

    def write_batch(
        self,
        crd_id: str,
        requests: list[dict[str, Any]],
        *,
        requested_version: str | None = None,
    ) -> list[WriteResult]:
        if len(requests) > self.limits.max_batch_objects:
            raise CRDConversionError(
                "batch exceeds fixed object limit",
                details={"batch": len(requests), "limit": self.limits.max_batch_objects},
            )
        with self._lock:
            self.metrics["batch_writes"] += 1
            crd = self._crd(crd_id)
            staged: list[tuple[dict[str, Any], str, Any]] = []
            for index, request in enumerate(requests):
                obj = request["object"]
                if json_size(obj) > self.limits.max_object_bytes:
                    raise CapacityExceededError(
                        "batch object exceeds fixed per-object byte budget",
                        details={"index": index, "object_bytes": json_size(obj), "max_object_bytes": self.limits.max_object_bytes},
                    )
                source_version = self._requested_version(crd, obj, requested_version or request.get("version"))
                outcome = self.router.convert(
                    crd_id,
                    obj,
                    source_version,
                    crd.storage_version,
                    request_id=f"batch-{uuid.uuid4().hex}-{index}",
                    verify_roundtrip=True,
                )
                metadata = obj["metadata"]
                key = object_key(crd_id, metadata)
                staged.append((request, source_version, outcome))

            entries: list[dict[str, Any]] = []
            for request, source_version, outcome in staged:
                metadata = request["object"]["metadata"]
                entries.append(
                    {
                        "key": object_key(crd_id, metadata),
                        "crd_id": crd_id,
                        "namespace": metadata.get("namespace") or "default",
                        "name": metadata["name"],
                        "object": outcome.object,
                        "encoding_version": crd.storage_version,
                        "expected_rv": request.get("expected_rv"),
                        "expected_uid": request.get("expected_uid"),
                    }
                )
            records = self.storage.commit_batch(entries, self.now_ms())
            results: list[WriteResult] = []
            for (request, source_version, outcome), record in zip(staged, records):
                self.watch_hub.publish(
                    WatchEvent(
                        event_type="ADDED",
                        resource_version=record.resource_version,
                        key=record.key,
                        crd_id=crd_id,
                        at_ms=self.now_ms(),
                        record=record,
                    )
                )
                response_object = outcome.roundtrip_object
                if response_object is None:
                    response_object = self.registry.convert(
                        crd_id, record.object, record.encoding_version, source_version
                    ).object
                else:
                    response_object = deepcopy(response_object)
                    response_metadata = response_object.setdefault("metadata", {})
                    response_metadata["uid"] = record.uid
                    response_metadata["namespace"] = record.namespace
                    response_metadata["name"] = record.name
                    response_metadata["resourceVersion"] = str(record.resource_version)
                results.append(
                    WriteResult(
                        object=response_object,
                        resource_version=str(record.resource_version),
                        uid=record.uid,
                        key=record.key,
                        crd_id=crd_id,
                        requested_version=source_version,
                        storage_version=crd.storage_version,
                        conversion=outcome.to_dict(),
                    )
                )
            return results

    def get(
        self,
        crd_id: str,
        name: str,
        namespace: str = "default",
        version: str | None = None,
    ) -> dict[str, Any]:
        with self._lock:
            self.metrics["gets"] += 1
            crd = self._crd(crd_id)
            target = version or crd.preferred_version()
            if target not in crd.served_versions():
                raise VersionNotServedError(f"version {target!r} is not served")
            key = f"{crd_id}/{namespace}/{name}"
            record = self.storage.get_record(key)
            if record is None:
                raise ObjectNotFoundError(f"{crd_id} {namespace}/{name} not found")
            return self._read_convert(record, target)

    def list(
        self,
        crd_id: str,
        *,
        version: str | None = None,
        namespace: str | None = None,
        limit: int | None = None,
        continue_token: str | None = None,
    ) -> ListResult:
        with self._lock:
            self.metrics["lists"] += 1
            crd = self._crd(crd_id)
            target = version or crd.preferred_version()
            if target not in crd.served_versions():
                raise VersionNotServedError(f"version {target!r} is not served")
            if limit is not None and (not isinstance(limit, int) or isinstance(limit, bool) or limit <= 0):
                raise CRDConversionError("limit must be a positive integer")

            if continue_token:
                token_data = decode_cursor(continue_token)
                cursor = self.cursors.get(token_data["cursor_id"])
                if cursor is None:
                    raise CursorExpiredError("pagination cursor was evicted or expired")
                if cursor.crd_id != crd_id or cursor.version != target:
                    raise CursorExpiredError("pagination cursor belongs to another CRD/version")
                if cursor.schema_epoch != crd.schema_epoch:
                    raise CursorExpiredError("CRD schema changed; restart the list from the first page")
            else:
                records = self.storage.list_records(crd_id, namespace)
                cursor = ListCursor(
                    cursor_id=f"cursor-{uuid.uuid4().hex}",
                    crd_id=crd_id,
                    version=target,
                    resource_version=self.storage.current_resource_version,
                    schema_epoch=crd.schema_epoch,
                    records=records,
                    created_at_ms=self.now_ms(),
                )
                self.cursors.put(cursor.cursor_id, cursor)

            page_size = limit if limit is not None else len(cursor.records) - cursor.index
            page_records = cursor.records[cursor.index : cursor.index + page_size]
            items = [self._read_convert(record, target) for record in page_records]
            cursor.index += len(page_records)

            next_token = None
            if cursor.index < len(cursor.records):
                next_token = encode_cursor({"cursor_id": cursor.cursor_id})
            else:
                self.cursors.pop(cursor.cursor_id, None)

            return ListResult(
                items=items,
                continue_token=next_token,
                resource_version=str(cursor.resource_version),
                total=len(cursor.records),
            )

    def watch(
        self,
        crd_id: str,
        *,
        version: str | None = None,
        resource_version: int | str | None = None,
    ) -> str:
        with self._lock:
            crd = self._crd(crd_id)
            target = version or crd.preferred_version()
            if target not in crd.served_versions():
                raise VersionNotServedError(f"version {target!r} is not served")
            start_rv = MemoryStorage.normalize_rv(resource_version)
            if start_rv is None:
                start_rv = self.storage.current_resource_version
            subscription = self.watch_hub.subscribe(crd_id, target, start_rv)
            return subscription.subscription_id

    def poll_watch(self, subscription_id: str, max_events: int = 100) -> list[dict[str, Any]]:
        with self._lock:
            self.metrics["watch_polls"] += 1
            subscription = self.watch_hub.get(subscription_id)
            if subscription.closed:
                raise CRDConversionError("watch subscription is closed")
            if subscription.overflow:
                raise WatchOverflowError(
                    "watch buffer exceeded its fixed cap; reconnect from the last resourceVersion",
                    details=subscription.queue.stats(),
                )
            events: list[dict[str, Any]] = []
            for _ in range(max_events):
                try:
                    event = subscription.queue.popleft()
                except IndexError:
                    break
                converted = self._read_convert(event.record, subscription.version) if event.record else None
                events.append(event.to_wire(converted))
                subscription.delivered += 1
            if not events and subscription.resync_required:
                raise WatchResyncRequiredError("CRD schema changed; reconnect to resynchronize")
            return events

    def close_watch(self, subscription_id: str) -> None:
        self.watch_hub.close(subscription_id)

    def migrate_storage(
        self,
        crd_id: str,
        target_version: str | None = None,
    ) -> dict[str, Any]:
        with self._lock:
            self.metrics["migrations"] += 1
            crd = self._crd(crd_id)
            target = target_version or crd.storage_version
            if target not in crd.versions:
                raise VersionNotServedError(f"unknown storage target {target}")
            records = self.storage.list_records(crd_id)
            report: dict[str, Any] = {
                "crd_id": crd_id,
                "target_version": target,
                "total": len(records),
                "already_current": 0,
                "migrated": 0,
                "failed": 0,
                "failed_keys": [],
                "at_ms": self.now_ms(),
            }
            for record in records:
                if record.encoding_version == target:
                    report["already_current"] += 1
                    continue
                try:
                    if self.migration_fault_hook is not None:
                        self.migration_fault_hook(record)
                    outcome = self.router.convert(
                        crd_id,
                        record.object,
                        record.encoding_version,
                        target,
                        verify_roundtrip=False,
                    )
                    self.storage.reencode(record.key, outcome.object, target, self.now_ms())
                    self.failed_objects.pop(record.key, None)
                    report["migrated"] += 1
                except Exception as exc:
                    report["failed"] += 1
                    report["failed_keys"].append(record.key)
                    self.metrics["migration_failures"] += 1
                    failure = {
                        "key": record.key,
                        "crd_id": crd_id,
                        "source_version": record.encoding_version,
                        "target_version": target,
                        "code": getattr(exc, "code", type(exc).__name__),
                        "message": str(exc),
                        "at_ms": self.now_ms(),
                    }
                    self.failed_objects.put(record.key, failure)
            report["status"] = "COMPLETE" if report["failed"] == 0 else "FAILED"
            self.migration_reports[crd_id] = report
            self.events.append({"type": "storage_migration", **{k: v for k, v in report.items() if k != "failed_keys"}})
            return report

    def wait_for_convergence(
        self,
        crd_id: str,
        *,
        deadline_ms: int | None = None,
        tick_ms: int | None = None,
    ) -> dict[str, Any]:
        deadline = self.limits.convergence_deadline_ms if deadline_ms is None else deadline_ms
        tick = self.limits.tick_ms if tick_ms is None else tick_ms
        start = self.clock.now_ms
        elapsed = 0
        while elapsed < deadline:
            self.advance(tick)
            elapsed = self.clock.now_ms - start
            if self.fleet.all_converged(crd_id, self.clock.now_ms):
                return {
                    "converged": True,
                    "elapsed_ms": elapsed,
                    "deadline_ms": deadline,
                    "replicas": self.fleet.stats(),
                }
        return {
            "converged": False,
            "elapsed_ms": elapsed,
            "deadline_ms": deadline,
            "replicas": self.fleet.stats(),
        }

    def memory_stats(self) -> dict[str, Any]:
        return {
            "objects": self.storage.count(),
            "failed_objects": self.failed_objects.stats(),
            "list_cursors": self.cursors.stats(),
            "watch_hub": self.watch_hub.stats(),
            "conversion_router": self.router.stats(),
            "server_events": self.events.stats(),
        }
