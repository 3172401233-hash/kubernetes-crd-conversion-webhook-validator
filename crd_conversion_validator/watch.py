"""Bounded watch subscriptions and ordered event delivery."""

from __future__ import annotations

import threading
import uuid
from dataclasses import dataclass, field
from typing import Any

from .bounded import BoundedQueue
from .config import ResourceLimits
from .storage import StoredObject


@dataclass
class WatchEvent:
    event_type: str
    resource_version: int
    key: str
    crd_id: str
    at_ms: int
    record: StoredObject | None = None

    def to_wire(self, converted_object: dict[str, Any] | None = None) -> dict[str, Any]:
        return {
            "type": self.event_type,
            "resourceVersion": str(self.resource_version),
            "key": self.key,
            "crdId": self.crd_id,
            "atMs": self.at_ms,
            "object": converted_object,
        }


@dataclass
class WatchSubscription:
    subscription_id: str
    crd_id: str
    version: str
    start_resource_version: int
    queue: BoundedQueue
    last_resource_version: int
    overflow: bool = False
    resync_required: bool = False
    closed: bool = False
    delivered: int = 0


class WatchHub:
    def __init__(self, limits: ResourceLimits) -> None:
        self.limits = limits
        self._subscriptions: dict[str, WatchSubscription] = {}
        self.lock = threading.RLock()

    def subscribe(self, crd_id: str, version: str, start_resource_version: int) -> WatchSubscription:
        with self.lock:
            active = sum(1 for sub in self._subscriptions.values() if not sub.closed)
            if active >= self.limits.max_watchers:
                from .errors import CapacityExceededError

                raise CapacityExceededError(
                    "watch subscription limit reached",
                    details={"max_watchers": self.limits.max_watchers},
                )
            subscription = WatchSubscription(
                subscription_id=f"watch-{uuid.uuid4().hex}",
                crd_id=crd_id,
                version=version,
                start_resource_version=start_resource_version,
                queue=BoundedQueue(
                    self.limits.max_pending_watch_events,
                    self.limits.max_pending_watch_bytes,
                    name=f"watch-{crd_id}",
                ),
                last_resource_version=start_resource_version,
            )
            self._subscriptions[subscription.subscription_id] = subscription
            return subscription

    def get(self, subscription_id: str) -> WatchSubscription:
        return self._subscriptions[subscription_id]

    def close(self, subscription_id: str) -> None:
        with self.lock:
            subscription = self._subscriptions.pop(subscription_id, None)
            if subscription is not None:
                subscription.closed = True
                subscription.queue.clear()

    def publish(self, event: WatchEvent) -> None:
        with self.lock:
            for subscription in self._subscriptions.values():
                if subscription.closed or subscription.crd_id != event.crd_id:
                    continue
                if event.resource_version <= subscription.last_resource_version:
                    continue
                accepted = subscription.queue.append(event)
                if not accepted:
                    subscription.overflow = True
                else:
                    subscription.last_resource_version = event.resource_version

    def invalidate_schema(self, crd_id: str) -> None:
        with self.lock:
            for subscription in self._subscriptions.values():
                if subscription.crd_id == crd_id and not subscription.closed:
                    subscription.resync_required = True

    def stats(self) -> dict[str, Any]:
        with self.lock:
            return {
                "subscriptions": len(self._subscriptions),
                "active": sum(1 for sub in self._subscriptions.values() if not sub.closed),
                "max_watchers": self.limits.max_watchers,
                "queues": [
                    {"id": sub.subscription_id, "crd_id": sub.crd_id, "version": sub.version, **sub.queue.stats()}
                    for sub in self._subscriptions.values()
                ],
            }
