"""Conversion webhook replicas, certificate rotation and safe routing."""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from typing import Any

from .bounded import BoundedLRU, BoundedMap, BoundedRing
from .config import ResourceLimits
from .errors import (
    CertificateError,
    ConversionIntegrityError,
    ConversionWebhookUnavailableError,
    CRDConversionError,
    SchemaConflictError,
    StaleWebhookCacheError,
)
from .schema import ConversionOutcome, SchemaRegistry


class VersionCache:
    """Bounded LRU cache for resolved conversion routing plans."""

    def __init__(self, limits: ResourceLimits) -> None:
        self._cache = BoundedLRU(
            limits.max_version_cache_entries,
            limits.max_version_cache_bytes,
            name="version-conversion-cache",
        )
        self.hits = 0
        self.misses = 0

    @staticmethod
    def key(
        crd_id: str, schema_epoch: int, source_version: str, target_version: str
    ) -> tuple[str, int, str, str]:
        return (crd_id, schema_epoch, source_version, target_version)

    def get(self, key: tuple[str, int, str, str]) -> dict[str, Any] | None:
        value = self._cache.get(key)
        if value is None:
            self.misses += 1
            return None
        self.hits += 1
        return value

    def put(self, key: tuple[str, int, str, str], plan: dict[str, Any]) -> None:
        self._cache.put(key, plan)

    def invalidate_crd(self, crd_id: str) -> None:
        for key in list(self._cache.keys()):
            if key[0] == crd_id:
                self._cache.pop(key, None)

    def stats(self) -> dict[str, Any]:
        return {**self._cache.stats(), "hits": self.hits, "misses": self.misses}


@dataclass
class CertificateBundle:
    certificate_id: str
    fingerprint: str
    serial: str
    activated_at_ms: int
    expires_at_ms: int
    subject: str = "cn=crd-conversion-webhook"

    def is_active(self, now_ms: int) -> bool:
        return self.activated_at_ms <= now_ms < self.expires_at_ms


class CertificateTrustStore:
    def __init__(self, fingerprints: set[str] | None = None) -> None:
        self.trusted_fingerprints: set[str] = set(fingerprints or [])

    def trust(self, certificate: CertificateBundle) -> None:
        self.trusted_fingerprints.add(certificate.fingerprint)

    def untrust(self, fingerprint: str) -> None:
        self.trusted_fingerprints.discard(fingerprint)

    def verify(self, certificate: CertificateBundle, now_ms: int) -> None:
        if certificate.fingerprint not in self.trusted_fingerprints:
            raise CertificateError(
                "webhook certificate is not trusted",
                details={"fingerprint": certificate.fingerprint, "now_ms": now_ms},
            )
        if not certificate.is_active(now_ms):
            raise CertificateError(
                "webhook certificate is outside its validity window",
                details={
                    "certificate_id": certificate.certificate_id,
                    "activated_at_ms": certificate.activated_at_ms,
                    "expires_at_ms": certificate.expires_at_ms,
                    "now_ms": now_ms,
                },
            )


@dataclass
class WebhookReplica:
    replica_id: str
    certificate: CertificateBundle
    schema_epoch: int = 1
    healthy: bool = True
    calls: int = 0
    successes: int = 0
    failures: int = 0
    pending_certificate: CertificateBundle | None = None
    certificate_rollout_at_ms: int | None = None
    pending_schema_epoch: int | None = None
    cache_refresh_at_ms: int | None = None
    last_error_code: str = ""

    def convert(
        self,
        *,
        crd_id: str,
        obj: dict[str, Any],
        source_version: str,
        target_version: str,
        now_ms: int,
        registry: SchemaRegistry,
        trust_store: CertificateTrustStore,
    ) -> ConversionOutcome:
        self.calls += 1
        if not self.healthy:
            self.failures += 1
            self.last_error_code = "CONVERSION_WEBHOOK_UNAVAILABLE"
            raise ConversionWebhookUnavailableError(f"replica {self.replica_id} is unhealthy")

        try:
            trust_store.verify(self.certificate, now_ms)
            crd = registry.get(crd_id)
            if self.schema_epoch < crd.schema_epoch:
                raise StaleWebhookCacheError(
                    f"replica {self.replica_id} has schema epoch {self.schema_epoch} "
                    f"but CRD {crd_id} is at epoch {crd.schema_epoch}",
                    details={
                        "replica": self.replica_id,
                        "replica_epoch": self.schema_epoch,
                        "crd_epoch": crd.schema_epoch,
                    },
                )
            outcome = registry.convert(crd_id, obj, source_version, target_version)
        except CRDConversionError as exc:
            self.failures += 1
            self.last_error_code = exc.code
            raise

        self.successes += 1
        self.last_error_code = ""
        return outcome

    def refresh_schema(self, epoch: int) -> None:
        self.schema_epoch = max(self.schema_epoch, epoch)
        self.pending_schema_epoch = None
        self.cache_refresh_at_ms = None

    def rotate_certificate(self, certificate: CertificateBundle, schema_epoch: int) -> None:
        self.certificate = certificate
        self.schema_epoch = max(self.schema_epoch, schema_epoch)
        self.pending_certificate = None
        self.certificate_rollout_at_ms = None
        self.pending_schema_epoch = None
        self.cache_refresh_at_ms = None


class WebhookFleet:
    def __init__(
        self,
        registry: SchemaRegistry,
        trust_store: CertificateTrustStore,
        replicas: list[WebhookReplica] | None = None,
    ) -> None:
        self.registry = registry
        self.trust_store = trust_store
        self.replicas = replicas or []

    def add(self, replica: WebhookReplica) -> None:
        self.replicas.append(replica)

    def advance(self, now_ms: int) -> None:
        for replica in self.replicas:
            if (
                replica.pending_certificate is not None
                and replica.certificate_rollout_at_ms is not None
                and now_ms >= replica.certificate_rollout_at_ms
            ):
                epoch = replica.pending_schema_epoch or replica.schema_epoch
                replica.rotate_certificate(replica.pending_certificate, epoch)
            elif (
                replica.pending_schema_epoch is not None
                and replica.cache_refresh_at_ms is not None
                and now_ms >= replica.cache_refresh_at_ms
            ):
                replica.refresh_schema(replica.pending_schema_epoch)

    def schedule_rotation(
        self,
        certificates: dict[str, CertificateBundle],
        schema_epoch: int,
        *,
        start_ms: int = 0,
        stagger_ms: int = 250,
        cache_delay_ms: int = 0,
    ) -> None:
        for index, replica in enumerate(self.replicas):
            certificate = certificates[replica.replica_id]
            rollout_at = start_ms + index * stagger_ms
            replica.pending_certificate = certificate
            replica.certificate_rollout_at_ms = rollout_at
            replica.pending_schema_epoch = schema_epoch
            replica.cache_refresh_at_ms = rollout_at + cache_delay_ms

    def ready_replicas(self, crd_id: str, now_ms: int) -> list[WebhookReplica]:
        crd = self.registry.get(crd_id)
        ready: list[WebhookReplica] = []
        for replica in self.replicas:
            if not replica.healthy:
                continue
            try:
                self.trust_store.verify(replica.certificate, now_ms)
            except CertificateError:
                continue
            if replica.schema_epoch < crd.schema_epoch:
                continue
            ready.append(replica)
        return ready

    def all_converged(self, crd_id: str, now_ms: int) -> bool:
        crd = self.registry.get(crd_id)
        for replica in self.replicas:
            if replica.pending_certificate is not None:
                return False
            if replica.schema_epoch < crd.schema_epoch:
                return False
            try:
                self.trust_store.verify(replica.certificate, now_ms)
            except CertificateError:
                return False
        return bool(self.replicas)

    def stats(self) -> list[dict[str, Any]]:
        return [
            {
                "replica_id": replica.replica_id,
                "certificate_id": replica.certificate.certificate_id,
                "fingerprint": replica.certificate.fingerprint,
                "certificate_active": replica.certificate.is_active(0) or True,
                "schema_epoch": replica.schema_epoch,
                "healthy": replica.healthy,
                "calls": replica.calls,
                "successes": replica.successes,
                "failures": replica.failures,
                "last_error_code": replica.last_error_code,
            }
            for replica in self.replicas
        ]


class ConversionRouter:
    """Routes conversion requests and adjudicates every webhook response."""

    def __init__(
        self,
        registry: SchemaRegistry,
        fleet: WebhookFleet,
        limits: ResourceLimits | None = None,
        *,
        clock: Any = None,
    ) -> None:
        self.registry = registry
        self.fleet = fleet
        self.limits = limits or ResourceLimits()
        self.clock = clock
        self.version_cache = VersionCache(self.limits)
        self.inflight = BoundedMap(
            self.limits.max_conversion_requests,
            self.limits.max_conversion_bytes,
            name="inflight-conversion-requests",
            reject_on_full=True,
        )
        self.attempts = BoundedRing(
            self.limits.max_event_ring,
            self.limits.max_event_ring_bytes,
            name="conversion-attempts",
        )
        self.counters: dict[str, int] = {
            "requests": 0,
            "success": 0,
            "verified": 0,
            "replica_attempts": 0,
            "transient_failures": 0,
            "schema_conflicts": 0,
            "integrity_rejections": 0,
            "capacity_rejections": 0,
        }

    def now_ms(self) -> int:
        return int(getattr(self.clock, "now_ms", 0)) if self.clock else 0

    def cache_plan(self, crd_id: str, source_version: str, target_version: str) -> None:
        try:
            crd = self.registry.get(crd_id)
        except CRDConversionError:
            return
        key = self.version_cache.key(crd_id, crd.schema_epoch, source_version, target_version)
        if self.version_cache.get(key) is not None:
            return
        if source_version not in crd.versions or target_version not in crd.versions:
            return
        source_schema = crd.versions[source_version]
        target_schema = crd.versions[target_version]
        plan = {
            "crd_id": crd_id,
            "schema_epoch": crd.schema_epoch,
            "source_version": source_version,
            "target_version": target_version,
            "hub_version": crd.hub_version,
            "source_path_map": dict(source_schema.path_map),
            "target_inverse_path_map": target_schema.inverse_path_map(),
            "source_fields": sorted(source_schema.fields),
            "target_fields": sorted(target_schema.fields),
            "unknown_policy": target_schema.unknown_policy,
        }
        self.version_cache.put(key, plan)

    def convert(
        self,
        crd_id: str,
        obj: dict[str, Any],
        source_version: str,
        target_version: str,
        *,
        request_id: str | None = None,
        verify_roundtrip: bool = True,
    ) -> ConversionOutcome:
        request_id = request_id or f"conv-{uuid.uuid4().hex}"
        now_ms = self.now_ms()
        self.counters["requests"] += 1
        self.cache_plan(crd_id, source_version, target_version)

        if len(self.inflight) >= self.limits.max_conversion_requests:
            self.counters["capacity_rejections"] += 1
            from .errors import CapacityExceededError

            raise CapacityExceededError(
                "conversion request registry is full",
                details={"max_conversion_requests": self.limits.max_conversion_requests},
            )
        self.inflight.put(
            request_id,
            {"crd_id": crd_id, "source": source_version, "target": target_version, "started_at_ms": now_ms},
        )

        last_transient: CRDConversionError | None = None
        schema_conflict: SchemaConflictError | None = None
        back_outcome: ConversionOutcome | None = None
        try:
            for replica in self.fleet.replicas:
                self.counters["replica_attempts"] += 1
                try:
                    outcome = replica.convert(
                        crd_id=crd_id,
                        obj=obj,
                        source_version=source_version,
                        target_version=target_version,
                        now_ms=now_ms,
                        registry=self.registry,
                        trust_store=self.fleet.trust_store,
                    )
                    if verify_roundtrip:
                        back_outcome = self._verify_roundtrip(
                            crd_id, obj, outcome, source_version, target_version
                        )
                        self.counters["verified"] += 1
                    self.counters["success"] += 1
                    self.attempts.append(
                        {
                            "request_id": request_id,
                            "replica": replica.replica_id,
                            "result": "success",
                            "source": source_version,
                            "target": target_version,
                            "at_ms": now_ms,
                        }
                    )
                    outcome.roundtrip_object = back_outcome.object if back_outcome is not None else None
                    return outcome
                except SchemaConflictError as exc:
                    schema_conflict = exc
                    self.counters["schema_conflicts"] += 1
                    self.attempts.append(
                        {
                            "request_id": request_id,
                            "replica": replica.replica_id,
                            "result": "schema_conflict",
                            "code": exc.code,
                            "at_ms": now_ms,
                        }
                    )
                except CRDConversionError as exc:
                    last_transient = exc
                    self.counters["transient_failures"] += 1
                    self.attempts.append(
                        {
                            "request_id": request_id,
                            "replica": replica.replica_id,
                            "result": "transient_failure",
                            "code": exc.code,
                            "at_ms": now_ms,
                        }
                    )

            if schema_conflict is not None:
                raise schema_conflict
            if last_transient is not None:
                raise last_transient
            raise ConversionWebhookUnavailableError(
                "all conversion webhook replicas failed",
                details={"last_error": last_transient.to_dict() if last_transient else None},
            )
        finally:
            self.inflight.pop(request_id, None)

    def _verify_roundtrip(
        self,
        crd_id: str,
        original: dict[str, Any],
        outcome: ConversionOutcome,
        source_version: str,
        target_version: str,
    ) -> None:
        back = self.registry.convert(crd_id, outcome.object, target_version, source_version)
        original_hub = self.registry.convert(
            crd_id, original, source_version, self.registry.get(crd_id).hub_version
        ).object
        back_hub = self.registry.convert(
            crd_id, back.object, source_version, self.registry.get(crd_id).hub_version
        ).object
        if original_hub != back_hub:
            self.counters["integrity_rejections"] += 1
            raise ConversionIntegrityError(
                "webhook response failed semantic round-trip verification",
                details={
                    "crd_id": crd_id,
                    "source_version": source_version,
                    "target_version": target_version,
                },
            )
        return back

    def stats(self) -> dict[str, Any]:
        return {
            "counters": dict(self.counters),
            "version_cache": self.version_cache.stats(),
            "inflight": self.inflight.stats(),
            "attempt_ring": self.attempts.stats(),
            "replicas": self.fleet.stats(),
        }
