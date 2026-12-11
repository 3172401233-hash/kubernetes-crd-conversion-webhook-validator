"""In-memory transactional object storage with monotonic resource versions."""

from __future__ import annotations

import threading
from copy import deepcopy
from dataclasses import dataclass, field
from typing import Any

from .errors import ResourceConflictError, StaleResourceVersionError


@dataclass
class StoredObject:
    key: str
    crd_id: str
    namespace: str
    name: str
    object: dict[str, Any]
    encoding_version: str
    resource_version: int
    uid: str
    updated_at_ms: int

    def public_metadata(self) -> dict[str, Any]:
        return {
            "key": self.key,
            "crd_id": self.crd_id,
            "namespace": self.namespace,
            "name": self.name,
            "uid": self.uid,
            "resource_version": str(self.resource_version),
            "encoding_version": self.encoding_version,
            "updated_at_ms": self.updated_at_ms,
        }


@dataclass
class Tombstone:
    key: str
    uid: str
    resource_version: int
    deleted_at_ms: int


class MemoryStorage:
    """All mutations are guarded by one lock and assign monotonic RVs."""

    def __init__(self) -> None:
        self._objects: dict[str, StoredObject] = {}
        self._tombstones: dict[str, Tombstone] = {}
        self._resource_version = 0
        self.lock = threading.RLock()

    @property
    def current_resource_version(self) -> int:
        with self.lock:
            return self._resource_version

    @staticmethod
    def normalize_rv(value: Any) -> int | None:
        if value is None:
            return None
        if isinstance(value, int) and not isinstance(value, bool):
            return value
        return int(str(value))

    def get_record(self, key: str) -> StoredObject | None:
        with self.lock:
            record = self._objects.get(key)
            return deepcopy(record) if record is not None else None

    def get_tombstone(self, key: str) -> Tombstone | None:
        with self.lock:
            return self._tombstones.get(key)

    def list_records(self, crd_id: str | None = None, namespace: str | None = None) -> list[StoredObject]:
        with self.lock:
            records = list(self._objects.values())
        if crd_id is not None:
            records = [record for record in records if record.crd_id == crd_id]
        if namespace is not None:
            records = [record for record in records if record.namespace == namespace]
        records.sort(key=lambda record: record.key)
        return [deepcopy(record) for record in records]

    def put(
        self,
        *,
        key: str,
        crd_id: str,
        namespace: str,
        name: str,
        obj: dict[str, Any],
        encoding_version: str,
        updated_at_ms: int,
        expected_rv: Any = None,
        expected_uid: str | None = None,
    ) -> StoredObject:
        with self.lock:
            existing = self._objects.get(key)
            expected = self.normalize_rv(expected_rv)
            current_rv = existing.resource_version if existing else 0
            if expected is not None and expected != current_rv:
                raise StaleResourceVersionError(
                    "resourceVersion does not match the stored version",
                    details={"key": key, "expected_rv": expected, "current_rv": current_rv},
                )
            if expected_uid is not None and existing is not None and existing.uid != expected_uid:
                raise ResourceConflictError(
                    "object UID does not match the stored object",
                    details={"key": key, "expected_uid": expected_uid, "current_uid": existing.uid},
                )

            self._resource_version += 1
            resource_version = self._resource_version
            stored_object = deepcopy(obj)
            metadata = stored_object.setdefault("metadata", {})
            uid = existing.uid if existing is not None else metadata.get("uid") or f"uid-{key}-{resource_version}"
            metadata["uid"] = uid
            metadata["namespace"] = namespace
            metadata["name"] = name
            metadata["resourceVersion"] = str(resource_version)

            record = StoredObject(
                key=key,
                crd_id=crd_id,
                namespace=namespace,
                name=name,
                object=stored_object,
                encoding_version=encoding_version,
                resource_version=resource_version,
                uid=uid,
                updated_at_ms=updated_at_ms,
            )
            self._objects[key] = record
            self._tombstones.pop(key, None)
            return deepcopy(record)

    def commit_batch(self, entries: list[dict[str, Any]], updated_at_ms: int) -> list[StoredObject]:
        """Validate every CAS and commit all entries in one critical section."""

        with self.lock:
            prepared: list[tuple[dict[str, Any], StoredObject | None, int]] = []
            for entry in entries:
                key = entry["key"]
                existing = self._objects.get(key)
                expected = self.normalize_rv(entry.get("expected_rv"))
                current_rv = existing.resource_version if existing else 0
                if expected is not None and expected != current_rv:
                    raise StaleResourceVersionError(
                        "batch entry has a stale resourceVersion",
                        details={"key": key, "expected_rv": expected, "current_rv": current_rv},
                    )
                expected_uid = entry.get("expected_uid")
                if expected_uid and existing and existing.uid != expected_uid:
                    raise ResourceConflictError(
                        "batch entry UID conflict",
                        details={"key": key},
                    )
                prepared.append((entry, existing, current_rv))

            records: list[StoredObject] = []
            for entry, existing, _current_rv in prepared:
                self._resource_version += 1
                resource_version = self._resource_version
                stored_object = deepcopy(entry["object"])
                metadata = stored_object.setdefault("metadata", {})
                uid = existing.uid if existing is not None else metadata.get("uid") or f"uid-{entry['key']}-{resource_version}"
                metadata["uid"] = uid
                metadata["namespace"] = entry["namespace"]
                metadata["name"] = entry["name"]
                metadata["resourceVersion"] = str(resource_version)
                record = StoredObject(
                    key=entry["key"],
                    crd_id=entry["crd_id"],
                    namespace=entry["namespace"],
                    name=entry["name"],
                    object=stored_object,
                    encoding_version=entry["encoding_version"],
                    resource_version=resource_version,
                    uid=uid,
                    updated_at_ms=updated_at_ms,
                )
                self._objects[entry["key"]] = record
                self._tombstones.pop(entry["key"], None)
                records.append(deepcopy(record))
            return records

    def reencode(self, key: str, obj: dict[str, Any], encoding_version: str, updated_at_ms: int) -> StoredObject:
        with self.lock:
            record = self._objects.get(key)
            if record is None:
                raise KeyError(key)
            record.object = deepcopy(obj)
            record.object.setdefault("metadata", {})["resourceVersion"] = str(record.resource_version)
            record.encoding_version = encoding_version
            record.updated_at_ms = updated_at_ms
            return deepcopy(record)

    def delete(self, key: str, *, expected_rv: Any = None, deleted_at_ms: int) -> Tombstone:
        with self.lock:
            existing = self._objects.get(key)
            if existing is None:
                raise KeyError(key)
            expected = self.normalize_rv(expected_rv)
            if expected is not None and expected != existing.resource_version:
                raise StaleResourceVersionError(
                    "delete resourceVersion does not match",
                    details={"key": key, "expected_rv": expected, "current_rv": existing.resource_version},
                )
            self._resource_version += 1
            tombstone = Tombstone(
                key=key,
                uid=existing.uid,
                resource_version=self._resource_version,
                deleted_at_ms=deleted_at_ms,
            )
            self._tombstones[key] = tombstone
            del self._objects[key]
            return deepcopy(tombstone)

    def count(self, crd_id: str | None = None) -> int:
        with self.lock:
            if crd_id is None:
                return len(self._objects)
            return sum(1 for record in self._objects.values() if record.crd_id == crd_id)
