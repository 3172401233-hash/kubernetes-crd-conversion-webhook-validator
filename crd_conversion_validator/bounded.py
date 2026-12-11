"""Bounded in-memory containers with deterministic byte accounting."""

from __future__ import annotations

import json
from collections import OrderedDict, deque
from typing import Any, Iterator

from .errors import CapacityExceededError


_MISSING = object()


def json_size(value: Any) -> int:
    """Conservative JSON/object size used by all memory budgets."""

    try:
        text = json.dumps(
            value,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            default=lambda item: getattr(item, "__dict__", str(item)),
        )
    except (TypeError, ValueError):
        text = repr(value)
    return len(text.encode("utf-8")) + 64


class BoundedMap:
    """Dictionary with entry and estimated-byte caps.

    The default policy evicts the oldest entry when a new insertion would exceed
    a cap.  ``reject_on_full=True`` is used for request registries where silent
    eviction could hide an in-flight operation.
    """

    def __init__(
        self,
        max_entries: int,
        max_bytes: int | None = None,
        *,
        name: str = "bounded-map",
        reject_on_full: bool = False,
    ) -> None:
        if max_entries < 1:
            raise ValueError("max_entries must be positive")
        self.max_entries = max_entries
        self.max_bytes = max_bytes
        self.name = name
        self.reject_on_full = reject_on_full
        self._data: OrderedDict[Any, Any] = OrderedDict()
        self._sizes: dict[Any, int] = {}
        self.used_bytes = 0
        self.evicted = 0
        self.rejected = 0

    def __len__(self) -> int:
        return len(self._data)

    def __contains__(self, key: Any) -> bool:
        return key in self._data

    def __iter__(self) -> Iterator[Any]:
        return iter(self._data)

    def __getitem__(self, key: Any) -> Any:
        return self._data[key]

    def get(self, key: Any, default: Any = None) -> Any:
        return self._data.get(key, default)

    def keys(self) -> Any:
        return self._data.keys()

    def values(self) -> Any:
        return self._data.values()

    def items(self) -> Any:
        return self._data.items()

    def stats(self) -> dict[str, int | str]:
        return {
            "name": self.name,
            "entries": len(self._data),
            "max_entries": self.max_entries,
            "used_bytes": self.used_bytes,
            "max_bytes": self.max_bytes or 0,
            "evicted": self.evicted,
            "rejected": self.rejected,
        }

    def _remove_oldest(self) -> None:
        oldest = next(iter(self._data))
        self.pop(oldest, evicted=True)

    def put(self, key: Any, value: Any) -> None:
        size = json_size(key) + json_size(value)
        if self.max_bytes is not None and size > self.max_bytes:
            self.rejected += 1
            raise CapacityExceededError(
                f"{self.name}: single entry exceeds byte budget",
                details={"entry_bytes": size, "max_bytes": self.max_bytes},
            )

        old_size = self._sizes.get(key, 0)
        if key in self._data:
            self.used_bytes -= old_size

        if self.reject_on_full and key not in self._data and len(self._data) >= self.max_entries:
            self.rejected += 1
            raise CapacityExceededError(
                f"{self.name}: entry limit reached",
                details={"max_entries": self.max_entries},
            )

        while len(self._data) >= self.max_entries or (
            self.max_bytes is not None and self.used_bytes + size > self.max_bytes
        ):
            if not self._data:
                break
            self._remove_oldest()

        self._data[key] = value
        self._sizes[key] = size
        self.used_bytes += size

    def pop(self, key: Any, default: Any = _MISSING, *, evicted: bool = False) -> Any:
        if key not in self._data:
            if default is _MISSING:
                raise KeyError(key)
            return default
        value = self._data.pop(key)
        size = self._sizes.pop(key, 0)
        self.used_bytes -= size
        if evicted:
            self.evicted += 1
        return value

    def clear(self) -> None:
        self._data.clear()
        self._sizes.clear()
        self.used_bytes = 0


class BoundedLRU(BoundedMap):
    def __getitem__(self, key: Any) -> Any:
        value = self._data[key]
        self._data.move_to_end(key)
        return value

    def get(self, key: Any, default: Any = None) -> Any:
        if key not in self._data:
            return default
        self._data.move_to_end(key)
        return self._data[key]

    def put(self, key: Any, value: Any) -> None:
        super().put(key, value)
        if key in self._data:
            self._data.move_to_end(key)


class BoundedRing:
    """Ring buffer with hard entry and byte caps; oldest records are evicted."""

    def __init__(self, max_entries: int, max_bytes: int | None = None, name: str = "ring"):
        self.max_entries = max_entries
        self.max_bytes = max_bytes
        self.name = name
        self._items: deque[Any] = deque()
        self._sizes: deque[int] = deque()
        self.used_bytes = 0
        self.evicted = 0
        self.appended = 0

    def __len__(self) -> int:
        return len(self._items)

    def __iter__(self) -> Iterator[Any]:
        return iter(self._items)

    def stats(self) -> dict[str, int | str]:
        return {
            "name": self.name,
            "records": len(self._items),
            "max_records": self.max_entries,
            "used_bytes": self.used_bytes,
            "max_bytes": self.max_bytes or 0,
            "evicted": self.evicted,
            "appended": self.appended,
        }

    def append(self, value: Any) -> bool:
        size = json_size(value)
        self._items.append(value)
        self._sizes.append(size)
        self.used_bytes += size
        self.appended += 1
        while len(self._items) > self.max_entries or (
            self.max_bytes is not None and self.used_bytes > self.max_bytes
        ):
            self._evict_oldest()
        return True

    def _evict_oldest(self) -> None:
        if not self._items:
            return
        self._items.popleft()
        self.used_bytes -= self._sizes.popleft()
        self.evicted += 1

    def popleft(self) -> Any:
        value = self._items.popleft()
        self.used_bytes -= self._sizes.popleft()
        return value

    def peek(self) -> Any:
        return self._items[0] if self._items else None

    def clear(self) -> None:
        self._items.clear()
        self._sizes.clear()
        self.used_bytes = 0


class BoundedQueue:
    """FIFO queue that rejects publication once a hard budget is reached."""

    def __init__(self, max_events: int, max_bytes: int, name: str = "queue"):
        self.max_events = max_events
        self.max_bytes = max_bytes
        self.name = name
        self._items: deque[Any] = deque()
        self._sizes: deque[int] = deque()
        self.used_bytes = 0
        self.dropped = 0

    def __len__(self) -> int:
        return len(self._items)

    def can_accept(self, value: Any) -> bool:
        size = json_size(value)
        return len(self._items) < self.max_events and self.used_bytes + size <= self.max_bytes

    def append(self, value: Any) -> bool:
        size = json_size(value)
        if len(self._items) >= self.max_events or self.used_bytes + size > self.max_bytes:
            self.dropped += 1
            return False
        self._items.append(value)
        self._sizes.append(size)
        self.used_bytes += size
        return True

    def popleft(self) -> Any:
        value = self._items.popleft()
        self.used_bytes -= self._sizes.popleft()
        return value

    def clear(self) -> None:
        self._items.clear()
        self._sizes.clear()
        self.used_bytes = 0

    def stats(self) -> dict[str, int | str]:
        return {
            "name": self.name,
            "events": len(self._items),
            "max_events": self.max_events,
            "used_bytes": self.used_bytes,
            "max_bytes": self.max_bytes,
            "dropped": self.dropped,
        }
