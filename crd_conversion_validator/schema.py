"""CRD version schemas and lossless-ish deterministic conversion.

The converter is intentionally explicit and side-effect free.  Every conversion
goes through a declared hub version.  Path maps describe renames; defaults and
nullability are part of the schema; unknown fields are either preserved through
the conversion or explicitly pruned according to the CRD policy.
"""

from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass, field
from typing import Any

from .errors import SchemaConflictError

UNSET = object()

RESERVED_TOP_LEVEL = {"apiVersion", "kind", "metadata", "spec", "status"}


@dataclass(frozen=True)
class FieldSpec:
    path: str
    type: str = "string"
    default: Any = UNSET
    nullable: bool = False

    def has_default(self) -> bool:
        return self.default is not UNSET


@dataclass
class VersionSchema:
    version: str
    served: bool = True
    storage: bool = False
    unknown_policy: str = "preserve"
    fields: dict[str, FieldSpec] = field(default_factory=dict)
    path_map: dict[str, str] = field(default_factory=dict)

    def field(self, path: str) -> FieldSpec | None:
        return self.fields.get(path)

    def hub_path(self, local_path: str) -> str:
        return self.path_map.get(local_path, local_path)

    def inverse_path_map(self) -> dict[str, str]:
        return {hub_path: local_path for local_path, hub_path in self.path_map.items()}


@dataclass
class CRDDefinition:
    group: str
    plural: str
    kind: str
    versions: dict[str, VersionSchema]
    hub_version: str = "v1"
    storage_version: str = "v1"
    schema_epoch: int = 1

    def __post_init__(self) -> None:
        self.id = f"{self.plural}.{self.group}"
        if self.hub_version not in self.versions:
            raise ValueError(f"hub version {self.hub_version!r} is not declared")
        if self.storage_version not in self.versions:
            raise ValueError(f"storage version {self.storage_version!r} is not declared")

    def api_version(self, version: str) -> str:
        return f"{self.group}/{version}"

    def served_versions(self) -> list[str]:
        return [name for name, version in self.versions.items() if version.served]

    def preferred_version(self) -> str:
        served = self.served_versions()
        if not served:
            raise SchemaConflictError(f"CRD {self.id} has no served versions")
        for name in served:
            if self.versions[name].storage:
                return name
        return served[-1]


@dataclass
class ConversionOutcome:
    object: dict[str, Any]
    source_version: str
    target_version: str
    via_hub: str
    mapped_paths: list[str] = field(default_factory=list)
    defaulted_paths: list[str] = field(default_factory=list)
    pruned_paths: list[str] = field(default_factory=list)
    preserved_unknown_paths: list[str] = field(default_factory=list)
    roundtrip_object: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "object": self.object,
            "source_version": self.source_version,
            "target_version": self.target_version,
            "via_hub": self.via_hub,
            "mapped_paths": self.mapped_paths,
            "defaulted_paths": self.defaulted_paths,
            "pruned_paths": self.pruned_paths,
            "preserved_unknown_paths": self.preserved_unknown_paths,
        }


def split_path(path: str) -> list[str]:
    return [part for part in path.split(".") if part]


def get_path(root: Any, path: str) -> Any:
    current = root
    for part in split_path(path):
        if not isinstance(current, dict) or part not in current:
            return UNSET
        current = current[part]
    return current


def set_path(root: dict[str, Any], path: str, value: Any) -> None:
    parts = split_path(path)
    current = root
    for part in parts[:-1]:
        next_value = current.get(part)
        if not isinstance(next_value, dict):
            next_value = {}
            current[part] = next_value
        current = next_value
    current[parts[-1]] = value


def iter_leaf_paths(value: Any, prefix: str = ""):
    if isinstance(value, dict):
        for key, child in value.items():
            path = f"{prefix}.{key}" if prefix else str(key)
            yield from iter_leaf_paths(child, path)
    elif isinstance(value, list):
        yield prefix, value
    else:
        yield prefix, value


def validate_value(value: Any, spec: FieldSpec, path: str) -> None:
    if value is None:
        if not spec.nullable:
            raise SchemaConflictError(
                f"{path} must not be null",
                details={"path": path, "expected_type": spec.type},
            )
        return

    expected = spec.type
    if expected == "string" and not isinstance(value, str):
        raise SchemaConflictError(f"{path} must be string", details={"observed": type(value).__name__})
    elif expected == "integer" and (not isinstance(value, int) or isinstance(value, bool)):
        raise SchemaConflictError(f"{path} must be integer", details={"observed": type(value).__name__})
    elif expected == "number" and (not isinstance(value, (int, float)) or isinstance(value, bool)):
        raise SchemaConflictError(f"{path} must be number", details={"observed": type(value).__name__})
    elif expected == "boolean" and not isinstance(value, bool):
        raise SchemaConflictError(f"{path} must be boolean", details={"observed": type(value).__name__})
    elif expected == "array" and not isinstance(value, list):
        raise SchemaConflictError(f"{path} must be array", details={"observed": type(value).__name__})
    elif expected == "object" and not isinstance(value, dict):
        raise SchemaConflictError(f"{path} must be object", details={"observed": type(value).__name__})


class Converter:
    """Stateless path converter used by both the safe webhook and read paths."""

    def convert(
        self,
        obj: dict[str, Any],
        source: VersionSchema,
        target: VersionSchema,
        hub: VersionSchema,
        crd: CRDDefinition,
    ) -> ConversionOutcome:
        if not isinstance(obj, dict):
            raise SchemaConflictError("CRD object must be a JSON object")

        source_copy = deepcopy(obj)
        mapped: list[str] = []
        defaulted: list[str] = []
        pruned: list[str] = []
        preserved_unknown: list[str] = []

        self._apply_defaults(source_copy, source, defaulted)
        self._validate_present(source_copy, source)
        hub_object = self._to_hub(
            source_copy, source, hub, crd, mapped, pruned, preserved_unknown
        )
        self._apply_defaults(hub_object, hub, defaulted)
        self._validate_present(hub_object, hub)

        target_object = self._from_hub(
            hub_object, hub, target, crd, mapped, pruned, preserved_unknown
        )
        self._apply_defaults(target_object, target, defaulted)
        self._validate_present(target_object, target)

        return ConversionOutcome(
            object=target_object,
            source_version=source.version,
            target_version=target.version,
            via_hub=hub.version,
            mapped_paths=sorted(set(mapped)),
            defaulted_paths=sorted(set(defaulted)),
            pruned_paths=sorted(set(pruned)),
            preserved_unknown_paths=sorted(set(preserved_unknown)),
        )

    def _apply_defaults(
        self, root: dict[str, Any], schema: VersionSchema, defaulted: list[str]
    ) -> None:
        for path, spec in schema.fields.items():
            section, _, relative = path.partition(".")
            if section not in ("spec", "status") or section not in root:
                continue
            section_value = root[section]
            if not isinstance(section_value, dict):
                continue
            if get_path(section_value, relative) is UNSET and spec.has_default():
                set_path(section_value, relative, deepcopy(spec.default))
                defaulted.append(path)

    def _validate_present(self, root: dict[str, Any], schema: VersionSchema) -> None:
        for path, spec in schema.fields.items():
            section, _, relative = path.partition(".")
            if section not in root:
                continue
            section_value = root[section]
            if not isinstance(section_value, dict):
                if path in root:
                    validate_value(root[path], spec, path)
                continue
            value = get_path(section_value, relative)
            if value is not UNSET:
                validate_value(value, spec, path)

    def _new_version_object(
        self, source: dict[str, Any], schema: VersionSchema, crd: CRDDefinition
    ) -> dict[str, Any]:
        result: dict[str, Any] = {
            "apiVersion": crd.api_version(schema.version),
            "kind": source.get("kind", crd.kind),
        }
        if "metadata" in source:
            result["metadata"] = deepcopy(source["metadata"])
        return result

    def _copy_unknown_top_level(
        self,
        source: dict[str, Any],
        target: dict[str, Any],
        policy: str,
        pruned: list[str],
        preserved: list[str],
    ) -> None:
        for key, value in source.items():
            if key in RESERVED_TOP_LEVEL:
                continue
            path = key
            if policy == "preserve":
                target[key] = deepcopy(value)
                preserved.append(path)
            else:
                pruned.append(path)

    def _to_hub(
        self,
        source: dict[str, Any],
        source_schema: VersionSchema,
        hub_schema: VersionSchema,
        crd: CRDDefinition,
        mapped: list[str],
        pruned: list[str],
        preserved: list[str],
    ) -> dict[str, Any]:
        hub = self._new_version_object(source, hub_schema, crd)
        self._copy_unknown_top_level(source, hub, source_schema.unknown_policy, pruned, preserved)

        for section in ("spec", "status"):
            if section not in source or not isinstance(source[section], dict):
                continue
            source_section = source[section]
            for leaf_path, value in iter_leaf_paths(source_section):
                full_path = f"{section}.{leaf_path}"
                spec = source_schema.field(full_path)
                if spec is not None:
                    validate_value(value, spec, full_path)
                    hub_path = source_schema.hub_path(full_path)
                    set_path(hub, hub_path, deepcopy(value))
                    if hub_path != full_path:
                        mapped.append(f"{full_path} -> {hub_path}")
                elif source_schema.unknown_policy == "preserve":
                    set_path(hub, full_path, deepcopy(value))
                    preserved.append(full_path)
                else:
                    pruned.append(full_path)
        return hub

    def _from_hub(
        self,
        hub: dict[str, Any],
        hub_schema: VersionSchema,
        target_schema: VersionSchema,
        crd: CRDDefinition,
        mapped: list[str],
        pruned: list[str],
        preserved: list[str],
    ) -> dict[str, Any]:
        target = self._new_version_object(hub, target_schema, crd)
        inverse = target_schema.inverse_path_map()
        self._copy_unknown_top_level(hub, target, target_schema.unknown_policy, pruned, preserved)

        for section in ("spec", "status"):
            if section not in hub or not isinstance(hub[section], dict):
                continue
            hub_section = hub[section]
            for leaf_path, value in iter_leaf_paths(hub_section):
                hub_full_path = f"{section}.{leaf_path}"
                hub_spec = hub_schema.field(hub_full_path)
                if hub_spec is None:
                    if target_schema.unknown_policy == "preserve":
                        set_path(target, hub_full_path, deepcopy(value))
                        preserved.append(hub_full_path)
                    else:
                        pruned.append(hub_full_path)
                    continue

                target_full_path = inverse.get(hub_full_path, hub_full_path)
                target_spec = target_schema.field(target_full_path)
                if target_spec is None:
                    if target_schema.unknown_policy == "preserve":
                        set_path(target, hub_full_path, deepcopy(value))
                        preserved.append(hub_full_path)
                    else:
                        pruned.append(hub_full_path)
                    continue

                validate_value(value, target_spec, target_full_path)
                set_path(target, target_full_path, deepcopy(value))
                if target_full_path != hub_full_path:
                    mapped.append(f"{hub_full_path} -> {target_full_path}")
        return target


class SchemaRegistry:
    def __init__(self) -> None:
        self._crds: dict[str, CRDDefinition] = {}
        self.converter = Converter()

    def register(self, crd: CRDDefinition) -> None:
        self._crds[crd.id] = crd

    def get(self, crd_id: str) -> CRDDefinition:
        try:
            return self._crds[crd_id]
        except KeyError as exc:
            raise SchemaConflictError(f"unknown CRD {crd_id}") from exc

    def require(self, crd_id: str) -> CRDDefinition:
        return self.get(crd_id)

    def all(self) -> list[CRDDefinition]:
        return list(self._crds.values())

    def convert(
        self,
        crd_id: str,
        obj: dict[str, Any],
        source_version: str,
        target_version: str,
    ) -> ConversionOutcome:
        crd = self.get(crd_id)
        if source_version not in crd.versions:
            raise SchemaConflictError(
                f"{crd.id}: source version {source_version!r} is not declared"
            )
        if target_version not in crd.versions:
            raise SchemaConflictError(
                f"{crd.id}: target version {target_version!r} is not declared"
            )
        return self.converter.convert(
            obj,
            crd.versions[source_version],
            crd.versions[target_version],
            crd.versions[crd.hub_version],
            crd,
        )

    def semantic_hub(self, crd_id: str, obj: dict[str, Any], version: str) -> dict[str, Any]:
        crd = self.get(crd_id)
        outcome = self.convert(crd_id, obj, version, crd.hub_version)
        return outcome.object


def field(path: str, type_name: str = "string", default: Any = UNSET, nullable: bool = False) -> FieldSpec:
    return FieldSpec(path=path, type=type_name, default=default, nullable=nullable)


def widget_crd(
    *,
    v1_served: bool = True,
    alpha_served: bool = True,
    beta_served: bool = True,
    storage_version: str = "v1beta1",
    schema_epoch: int = 1,
) -> CRDDefinition:
    alpha_fields = {
        "spec.replicas": field("spec.replicas", "integer", 1),
        "spec.desc": field("spec.desc", "string", ""),
        "spec.enabled": field("spec.enabled", "boolean", True),
        "spec.zone": field("spec.zone", "string", "alpha-default"),
        "spec.note": field("spec.note", "string", nullable=True),
        "spec.tags": field("spec.tags", "array", []),
        "spec.config.timeoutSeconds": field("spec.config.timeoutSeconds", "integer", 30),
        "spec.config.retries": field("spec.config.retries", "integer", 3),
        "status.phase": field("status.phase", "string", "Pending"),
        "status.ready": field("status.ready", "boolean", False),
    }
    beta_fields = {
        "spec.replicaCount": field("spec.replicaCount", "integer", 1),
        "spec.description": field("spec.description", "string", ""),
        "spec.enabled": field("spec.enabled", "boolean", True),
        "spec.zone": field("spec.zone", "string", "beta-default"),
        "spec.note": field("spec.note", "string", nullable=True),
        "spec.tags": field("spec.tags", "array", []),
        "spec.config.timeout": field("spec.config.timeout", "integer", 30),
        "spec.config.retries": field("spec.config.retries", "integer", 3),
        "status.state": field("status.state", "string", "Pending"),
        "status.ready": field("status.ready", "boolean", False),
    }
    v1_fields = {
        "spec.replicas": field("spec.replicas", "integer", 1),
        "spec.description": field("spec.description", "string", ""),
        "spec.enabled": field("spec.enabled", "boolean", True),
        "spec.zone": field("spec.zone", "string", "v1-default"),
        "spec.note": field("spec.note", "string", nullable=True),
        "spec.tags": field("spec.tags", "array", []),
        "spec.config.timeoutSeconds": field("spec.config.timeoutSeconds", "integer", 30),
        "spec.config.retries": field("spec.config.retries", "integer", 3),
        "status.phase": field("status.phase", "string", "Pending"),
        "status.observedReplicas": field("status.observedReplicas", "integer", 0),
        "status.ready": field("status.ready", "boolean", False),
    }

    alpha = VersionSchema(
        version="v1alpha1",
        served=alpha_served,
        storage=False,
        unknown_policy="preserve",
        fields=alpha_fields,
        path_map={"spec.desc": "spec.description"},
    )
    beta = VersionSchema(
        version="v1beta1",
        served=beta_served,
        storage=(storage_version == "v1beta1"),
        unknown_policy="preserve",
        fields=beta_fields,
        path_map={
            "spec.replicaCount": "spec.replicas",
            "spec.config.timeout": "spec.config.timeoutSeconds",
            "status.state": "status.phase",
        },
    )
    v1 = VersionSchema(
        version="v1",
        served=v1_served,
        storage=(storage_version == "v1"),
        unknown_policy="preserve",
        fields=v1_fields,
    )
    return CRDDefinition(
        group="example.com",
        plural="widgets",
        kind="Widget",
        versions={"v1alpha1": alpha, "v1beta1": beta, "v1": v1},
        hub_version="v1",
        storage_version=storage_version,
        schema_epoch=schema_epoch,
    )


def backup_crd(*, served: bool = True) -> CRDDefinition:
    return CRDDefinition(
        group="ops.example.com",
        plural="backups",
        kind="Backup",
        hub_version="v1",
        storage_version="v1",
        versions={
            "v1": VersionSchema(
                version="v1",
                served=served,
                storage=True,
                unknown_policy="preserve",
                fields={
                    "spec.sourceBucket": field("spec.sourceBucket", "string", "primary"),
                    "spec.prefix": field("spec.prefix", "string", "backups/"),
                    "spec.encrypted": field("spec.encrypted", "boolean", True),
                    "status.lastBackupTime": field("status.lastBackupTime", "string"),
                    "status.backupCount": field("status.backupCount", "integer", 0),
                },
            )
        },
    )


def trimmed_widget_crd(*, policy: str = "prune") -> CRDDefinition:
    return CRDDefinition(
        group="prune.example.com",
        plural="trimmedwidgets",
        kind="TrimmedWidget",
        hub_version="v1",
        storage_version="v1",
        versions={
            "v1": VersionSchema(
                version="v1",
                served=True,
                storage=True,
                unknown_policy=policy,
                fields={"spec.name": field("spec.name", "string", "trimmed")},
            )
        },
    )


def default_registry() -> SchemaRegistry:
    registry = SchemaRegistry()
    registry.register(widget_crd())
    registry.register(backup_crd())
    registry.register(trimmed_widget_crd())
    return registry
