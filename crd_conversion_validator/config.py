"""Fixed resource budgets and acceptance thresholds.

The validator is deterministic and in-process.  The limits are explicit so tests
and acceptance gates can prove that long-running simulations cannot grow without
bound.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class ResourceLimits:
    """Hard caps for every long-lived or request-scoped structure."""

    max_conversion_requests: int = 1024
    max_conversion_bytes: int = 8 * 1024 * 1024
    max_version_cache_entries: int = 64
    max_version_cache_bytes: int = 4 * 1024 * 1024
    max_failed_objects: int = 512
    max_failed_object_bytes: int = 2 * 1024 * 1024
    max_watchers: int = 128
    max_pending_watch_events: int = 1024
    max_pending_watch_bytes: int = 4 * 1024 * 1024
    max_list_cursors: int = 32
    max_list_cursor_bytes: int = 4 * 1024 * 1024
    max_event_ring: int = 4096
    max_event_ring_bytes: int = 8 * 1024 * 1024
    max_batch_objects: int = 256
    max_object_bytes: int = 256 * 1024

    convergence_deadline_ms: int = 2000
    tick_ms: int = 250
    valid_success_threshold: float = 0.999
    campaign_load: int = 1200
    seed: int = 82292


DEFAULT_LIMITS = ResourceLimits()
