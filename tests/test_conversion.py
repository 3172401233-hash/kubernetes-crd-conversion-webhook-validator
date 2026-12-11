import unittest

from crd_conversion_validator.errors import SchemaConflictError
from crd_conversion_validator.schema import default_registry, trimmed_widget_crd
from crd_conversion_validator.scenarios import WIDGET_CRD, widget_object


class ConversionSemanticsTests(unittest.TestCase):
    def setUp(self):
        self.registry = default_registry()

    def test_alpha_defaults_null_unknown_and_status_roundtrip(self):
        obj = {
            "apiVersion": "example.com/v1alpha1",
            "kind": "Widget",
            "metadata": {"name": "alpha-rich", "namespace": "ns"},
            "spec": {
                "note": None,
                "tags": ["prod"],
                "config": {"timeoutSeconds": 12},
                "x-unknown": {"keep": [True, "value"]},
            },
            "status": {"phase": "Running", "ready": True, "status-extra": "yes"},
        }
        to_v1 = self.registry.convert(WIDGET_CRD, obj, "v1alpha1", "v1")
        spec = to_v1.object["spec"]
        self.assertEqual(to_v1.object["apiVersion"], "example.com/v1")
        self.assertEqual(spec["replicas"], 1)
        self.assertEqual(spec["zone"], "alpha-default")
        self.assertIsNone(spec["note"])
        self.assertEqual(spec["x-unknown"], {"keep": [True, "value"]})
        self.assertEqual(to_v1.object["status"]["phase"], "Running")
        self.assertEqual(to_v1.object["status"]["status-extra"], "yes")

        back = self.registry.convert(WIDGET_CRD, to_v1.object, "v1", "v1alpha1")
        back_spec = back.object["spec"]
        self.assertEqual(back.object["apiVersion"], "example.com/v1alpha1")
        self.assertEqual(back_spec["replicas"], 1)
        self.assertIsNone(back_spec["note"])
        self.assertEqual(back_spec["x-unknown"], {"keep": [True, "value"]})
        self.assertEqual(back.object["status"]["phase"], "Running")
        self.assertEqual(back.object["status"]["status-extra"], "yes")

    def test_beta_renamed_fields_map_through_hub_and_back(self):
        obj = widget_object("v1beta1", "rename", 2, "ns")
        to_v1 = self.registry.convert(WIDGET_CRD, obj, "v1beta1", "v1")
        self.assertEqual(to_v1.object["spec"]["replicas"], 3)
        self.assertEqual(to_v1.object["spec"]["config"]["timeoutSeconds"], 22)
        self.assertEqual(to_v1.object["status"]["phase"], "Running")

        back = self.registry.convert(WIDGET_CRD, to_v1.object, "v1", "v1beta1")
        self.assertEqual(back.object["spec"]["replicaCount"], 3)
        self.assertEqual(back.object["spec"]["config"]["timeout"], 22)
        self.assertEqual(back.object["status"]["state"], "Running")

    def test_v1_nullable_fixture_keeps_explicit_null(self):
        obj = widget_object("v1", "nullable", 3, "ns")
        self.assertIsNone(obj["spec"]["note"])
        converted = self.registry.convert(WIDGET_CRD, obj, "v1", "v1")
        self.assertIn("note", converted.object["spec"])
        self.assertIsNone(converted.object["spec"]["note"])

    def test_type_conflict_is_rejected(self):
        obj = widget_object("v1", "bad-type", 1, "ns")
        obj["spec"]["replicas"] = "three"
        with self.assertRaises(SchemaConflictError) as ctx:
            self.registry.convert(WIDGET_CRD, obj, "v1", "v1")
        self.assertEqual(ctx.exception.code, "SCHEMA_CONFLICT")

    def test_nonnullable_null_is_rejected(self):
        obj = widget_object("v1", "null-replicas", 1, "ns")
        obj["spec"]["replicas"] = None
        with self.assertRaises(SchemaConflictError):
            self.registry.convert(WIDGET_CRD, obj, "v1", "v1")

    def test_unknown_version_rejected(self):
        obj = widget_object("v1", "bad-version", 1)
        with self.assertRaises(SchemaConflictError):
            self.registry.convert(WIDGET_CRD, obj, "v9", "v1")

    def test_prune_policy_explicitly_drops_unknown(self):
        registry = default_registry()
        registry.register(trimmed_widget_crd(policy="prune"))
        crd_id = "trimmedwidgets.prune.example.com"
        obj = {
            "apiVersion": "prune.example.com/v1",
            "kind": "TrimmedWidget",
            "metadata": {"name": "trimmed"},
            "spec": {"name": "known", "removed": {"deep": True}},
        }
        outcome = registry.convert(crd_id, obj, "v1", "v1")
        self.assertEqual(outcome.object["spec"], {"name": "known"})
        self.assertTrue(any(path == "spec.removed.deep" or path.startswith("spec.removed.") for path in outcome.pruned_paths))

    def test_preserve_policy_keeps_unknown(self):
        crd = trimmed_widget_crd(policy="preserve")
        registry = default_registry()
        registry.register(crd)
        crd_id = crd.id
        obj = {
            "apiVersion": "prune.example.com/v1",
            "kind": "TrimmedWidget",
            "metadata": {"name": "preserved"},
            "spec": {"name": "known", "kept": {"value": 1}},
        }
        outcome = registry.convert(crd_id, obj, "v1", "v1")
        self.assertEqual(outcome.object["spec"]["kept"], {"value": 1})
        self.assertTrue(any(path == "spec.kept.value" or path.startswith("spec.kept.") for path in outcome.preserved_unknown_paths))


if __name__ == "__main__":
    unittest.main()
