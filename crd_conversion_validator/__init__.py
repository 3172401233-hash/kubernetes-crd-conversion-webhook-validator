"""Deterministic Kubernetes CRD conversion webhook consistency validator."""

from .config import DEFAULT_LIMITS, ResourceLimits
from .errors import (
    CRDConversionError,
    CapacityExceededError,
    CertificateError,
    ConversionIntegrityError,
    ConversionWebhookUnavailableError,
    CursorExpiredError,
    ObjectNotFoundError,
    SchemaConflictError,
    StaleResourceVersionError,
    StaleWebhookCacheError,
    VersionNotServedError,
    WatchOverflowError,
)
from .schema import CRDDefinition, FieldSpec, SchemaRegistry, VersionSchema, default_registry
from .server import CRDAPIServer, ListResult, WriteResult
from .webhook import CertificateBundle, ConversionRouter, WebhookFleet, WebhookReplica

__version__ = "1.0.0"

__all__ = [
    "DEFAULT_LIMITS",
    "ResourceLimits",
    "CRDConversionError",
    "CapacityExceededError",
    "CertificateError",
    "ConversionIntegrityError",
    "ConversionWebhookUnavailableError",
    "CursorExpiredError",
    "ObjectNotFoundError",
    "SchemaConflictError",
    "StaleResourceVersionError",
    "StaleWebhookCacheError",
    "VersionNotServedError",
    "WatchOverflowError",
    "CRDDefinition",
    "FieldSpec",
    "SchemaRegistry",
    "VersionSchema",
    "default_registry",
    "CRDAPIServer",
    "ListResult",
    "WriteResult",
    "CertificateBundle",
    "ConversionRouter",
    "WebhookFleet",
    "WebhookReplica",
    "__version__",
]
