"""Stable error codes used by the simulator, tests, CLI and report."""

from __future__ import annotations

from typing import Any


class CRDConversionError(Exception):
    code = "CRD_CONVERSION_ERROR"
    http_status = 500

    def __init__(self, message: str, *, details: dict[str, Any] | None = None):
        super().__init__(message)
        self.message = message
        self.details = details or {}

    def to_dict(self) -> dict[str, Any]:
        return {"code": self.code, "message": self.message, "details": self.details}


class VersionNotServedError(CRDConversionError):
    code = "VERSION_NOT_SERVED"
    http_status = 404


class SchemaConflictError(CRDConversionError):
    code = "SCHEMA_CONFLICT"
    http_status = 422


class ConversionIntegrityError(SchemaConflictError):
    code = "CONVERSION_ROUNDTRIP_MISMATCH"


class ConversionWebhookUnavailableError(CRDConversionError):
    code = "CONVERSION_WEBHOOK_UNAVAILABLE"
    http_status = 503


class CertificateError(CRDConversionError):
    code = "WEBHOOK_CERTIFICATE_INVALID"
    http_status = 503


class StaleWebhookCacheError(CRDConversionError):
    code = "STALE_WEBHOOK_SCHEMA_CACHE"
    http_status = 503


class StaleResourceVersionError(CRDConversionError):
    code = "STALE_RESOURCE_VERSION"
    http_status = 409


class ResourceConflictError(CRDConversionError):
    code = "RESOURCE_CONFLICT"
    http_status = 409


class ObjectNotFoundError(CRDConversionError):
    code = "OBJECT_NOT_FOUND"
    http_status = 404


class CapacityExceededError(CRDConversionError):
    code = "MEMORY_CAPACITY_EXCEEDED"
    http_status = 507


class WatchOverflowError(CRDConversionError):
    code = "WATCH_BUFFER_OVERFLOW"
    http_status = 410


class WatchResyncRequiredError(CRDConversionError):
    code = "WATCH_RESYNC_REQUIRED"
    http_status = 410


class CursorExpiredError(CRDConversionError):
    code = "LIST_CURSOR_EXPIRED"
    http_status = 410


class AtomicBatchError(CRDConversionError):
    code = "ATOMIC_BATCH_REJECTED"
    http_status = 422


class MigrationFailedError(CRDConversionError):
    code = "STORAGE_MIGRATION_INCOMPLETE"
    http_status = 500
