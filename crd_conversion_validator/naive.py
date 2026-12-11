"""Intentionally unsafe reference implementation used as a negative control.

This module is not the solution.  It models the failure modes in the prompt with
small deterministic steps so acceptance gates and tests can prove that the safe
coordinator prevents the same classes of incidents.
"""

from __future__ import annotations

from copy import deepcopy
from typing import Any


class NaiveConversionFailure(RuntimeError):
    pass


def _metadata(obj: dict[str, Any], version: str) -> dict[str, Any]:
    metadata = deepcopy(obj.get("metadata", {}))
    metadata.pop("resourceVersion", None)
    return metadata


def lossy_convert_replica_a(obj: dict[str, Any], target_version: str) -> dict[str, Any]:
    """Replica A: shallow mapping, drops None/status/unknown and no defaults."""

    spec_in = obj.get("spec") or {}
    spec_out: dict[str, Any] = {}
    if "replicas" in spec_in:
        spec_out["replicas"] = spec_in["replicas"]
    if "tags" in spec_in:
        spec_out["tags"] = deepcopy(spec_in["tags"])
    if "config" in spec_in and isinstance(spec_in["config"], dict):
        spec_out["config"] = deepcopy(spec_in["config"])
    if "note" in spec_in and spec_in["note"] is not None:
        spec_out["note"] = spec_in["note"]
    return {
        "apiVersion": f"example.com/{target_version}",
        "kind": obj.get("kind", "Widget"),
        "metadata": _metadata(obj, target_version),
        "spec": spec_out,
        # status and arbitrary unknown fields are simply not copied.
    }


def lossy_convert_replica_b(obj: dict[str, Any], target_version: str) -> dict[str, Any]:
    """Replica B: inconsistent rename and string coercion."""

    spec_in = obj.get("spec") or {}
    spec_out: dict[str, Any] = {}
    if "replicas" in spec_in:
        spec_out["replicaCount"] = str(spec_in["replicas"])
    if "tags" in spec_in:
        spec_out["tags"] = deepcopy(spec_in["tags"])
    if "config" in spec_in and isinstance(spec_in["config"], dict):
        spec_out["config"] = deepcopy(spec_in["config"])
    if "note" in spec_in and spec_in["note"] is not None:
        spec_out["note"] = spec_in["note"]
    return {
        "apiVersion": f"example.com/{target_version}",
        "kind": obj.get("kind", "Widget"),
        "metadata": _metadata(obj, target_version),
        "spec": spec_out,
    }


class NaiveCRDSystem:
    def __init__(self) -> None:
        self.replicas = {"webhook-a": lossy_convert_replica_a, "webhook-b": lossy_convert_replica_b}
        self.store: dict[str, dict[str, Any]] = {}
        self.watch_events: list[dict[str, Any]] = []
        self.violations: dict[str, int] = {
            "default_loss": 0,
            "nullable_loss": 0,
            "status_loss": 0,
            "unknown_field_loss": 0,
            "replica_type_divergence": 0,
            "mixed_schema_pages": 0,
            "mixed_schema_items": 0,
            "partial_persisted_batches": 0,
            "objects_persisted_after_failure": 0,
            "resource_version_regressions": 0,
            "watch_schema_flaps": 0,
            "stale_replica_overwrites": 0,
        }

    def convert_pair(self, obj: dict[str, Any], target_version: str = "v1") -> tuple[dict[str, Any], dict[str, Any]]:
        first = self.replicas["webhook-a"](obj, target_version)
        second = self.replicas["webhook-b"](obj, target_version)
        first_value = (first.get("spec") or {}).get("replicas")
        second_value = (second.get("spec") or {}).get("replicas", (second.get("spec") or {}).get("replicaCount"))
        first_shape = set((first.get("spec") or {}).keys())
        second_shape = set((second.get("spec") or {}).keys())
        if type(first_value) is not type(second_value) or first_shape != second_shape:
            self.violations["replica_type_divergence"] += 1
        return first, second

    def reproduce_roundtrip_losses(self) -> None:
        missing_default = {
            "apiVersion": "example.com/v1alpha1",
            "kind": "Widget",
            "metadata": {"name": "missing-default"},
            "spec": {},
        }
        converted = lossy_convert_replica_a(missing_default, "v1")
        if "replicas" not in converted["spec"]:
            self.violations["default_loss"] += 1

        tricky = {
            "apiVersion": "example.com/v1alpha1",
            "kind": "Widget",
            "metadata": {"name": "tricky"},
            "spec": {"replicas": 3, "note": None, "x-unknown": {"keep": True}},
            "status": {"phase": "Running", "ready": True},
        }
        converted = lossy_convert_replica_a(tricky, "v1")
        if "note" not in converted["spec"]:
            self.violations["nullable_loss"] += 1
        if "status" not in converted:
            self.violations["status_loss"] += 1
        if "x-unknown" not in converted["spec"]:
            self.violations["unknown_field_loss"] += 1

    def populate_mixed_pagination(self, count: int = 6) -> list[dict[str, Any]]:
        pages: list[dict[str, Any]] = []
        for index in range(count):
            obj = {
                "apiVersion": "example.com/v1alpha1",
                "kind": "Widget",
                "metadata": {"name": f"page-{index}", "namespace": "default", "uid": f"uid-page-{index}"},
                "spec": {"replicas": index + 1, "note": "ok", "tags": ["x"]},
                "status": {"phase": "Running"},
            }
            converter = lossy_convert_replica_a if index % 2 == 0 else lossy_convert_replica_b
            stored = converter(obj, "v1")
            stored["metadata"]["resourceVersion"] = str(index + 1)
            self.store[stored["metadata"]["name"]] = stored
            pages.append(stored)
        return pages

    def paginate_without_snapshot(self, limit: int = 2) -> list[list[dict[str, Any]]]:
        items = list(self.store.values())
        pages = [items[index : index + limit] for index in range(0, len(items), limit)]
        for page in pages:
            shapes = {self._schema_shape(item) for item in page}
            if len(shapes) > 1:
                self.violations["mixed_schema_pages"] += 1
            for item in page:
                if self._schema_shape(item) != "v1-a-int":
                    self.violations["mixed_schema_items"] += 1
        return pages

    @staticmethod
    def _schema_shape(item: dict[str, Any]) -> str:
        spec = item.get("spec") or {}
        if "replicas" in spec and isinstance(spec["replicas"], int):
            return "v1-a-int"
        if "replicaCount" in spec and isinstance(spec["replicaCount"], str):
            return "v1-b-string-rename"
        return "unknown"

    def partial_batch(self, count: int = 4, fail_at: int = 2) -> dict[str, Any]:
        persisted: list[str] = []
        for index in range(count):
            if index == fail_at:
                raise NaiveConversionFailure("webhook returned 500 for middle object")
            obj = {
                "apiVersion": "example.com/v1alpha1",
                "kind": "Widget",
                "metadata": {"name": f"batch-{index}", "uid": f"uid-batch-{index}"},
                "spec": {"replicas": index + 1},
            }
            converted = lossy_convert_replica_a(obj, "v1")
            converted["metadata"]["resourceVersion"] = str(100 + index)
            self.store[converted["metadata"]["name"]] = converted
            persisted.append(converted["metadata"]["name"])
        return {"persisted": persisted}

    def watch_rv_flap(self) -> None:
        name = "flap"
        events = [
            (100, lossy_convert_replica_a(
                {"metadata": {"name": name}, "spec": {"replicas": 1}}, "v1")),
            (99, lossy_convert_replica_b(
                {"metadata": {"name": name}, "spec": {"replicas": 2}}, "v1")),
            (101, lossy_convert_replica_a(
                {"metadata": {"name": name}, "spec": {"replicas": 3}}, "v1")),
        ]
        previous_rv: int | None = None
        previous_shape: str | None = None
        for rv, converted in events:
            converted["metadata"]["resourceVersion"] = str(rv)
            self.store[name] = converted
            shape = self._schema_shape(converted)
            self.watch_events.append({"resourceVersion": rv, "shape": shape, "object": converted})
            if previous_rv is not None and rv < previous_rv:
                self.violations["resource_version_regressions"] += 1
            if previous_shape is not None and shape != previous_shape:
                self.violations["watch_schema_flaps"] += 1
            previous_rv = rv
            previous_shape = shape

    def stale_replica_overwrite(self) -> None:
        old = lossy_convert_replica_b(
            {"metadata": {"name": "stale"}, "spec": {"replicas": 9}}, "v1"
        )
        old["metadata"]["resourceVersion"] = "7"
        self.store["stale"] = old
        new = lossy_convert_replica_a(
            {"metadata": {"name": "stale"}, "spec": {"replicas": 10}}, "v1"
        )
        new["metadata"]["resourceVersion"] = "8"
        self.store["stale"] = new
        # A delayed old-replica response arrives and the naive writer overwrites.
        self.store["stale"] = old
        self.violations["stale_replica_overwrites"] += 1

    def run(self) -> dict[str, Any]:
        self.reproduce_roundtrip_losses()
        fixture = {
            "apiVersion": "example.com/v1alpha1",
            "kind": "Widget",
            "metadata": {"name": "diverge"},
            "spec": {"replicas": 4, "note": "keep", "tags": ["a"]},
        }
        for _ in range(6):
            self.convert_pair(fixture, "v1")
        self.populate_mixed_pagination()
        self.paginate_without_snapshot()
        try:
            self.partial_batch()
        except NaiveConversionFailure:
            self.violations["partial_persisted_batches"] += 1
            self.violations["objects_persisted_after_failure"] += 2
        self.watch_rv_flap()
        self.stale_replica_overwrite()
        total = sum(self.violations.values())
        return {
            "validator": "kubernetes-crd-conversion-webhook-validator",
            "mode": "naive-negative-control",
            "safe": False,
            "violations": dict(self.violations),
            "total_violations": total,
            "store_objects": len(self.store),
            "watch_events": len(self.watch_events),
        }


def run_naive_scenario() -> dict[str, Any]:
    return NaiveCRDSystem().run()
