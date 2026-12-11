import unittest

from crd_conversion_validator.config import ResourceLimits
from crd_conversion_validator.errors import (
    CapacityExceededError,
    CursorExpiredError,
    SchemaConflictError,
    StaleResourceVersionError,
    WatchOverflowError,
)
from crd_conversion_validator.scenarios import BACKUP_CRD, WIDGET_CRD, backup_object, build_safe_server, widget_object
from crd_conversion_validator.schema import widget_crd


class ServerReadWriteTests(unittest.TestCase):
    def setUp(self):
        self.server = build_safe_server()

    def test_write_get_preserves_identity_and_converts_version(self):
        obj = widget_object("v1alpha1", "identity", 1, "team")
        result = self.server.write_object(WIDGET_CRD, obj, requested_version="v1alpha1")
        self.assertEqual(result.uid, f"uid-v1alpha1-identity")
        direct = self.server.get(WIDGET_CRD, "identity", "team", "v1")
        alpha = self.server.get(WIDGET_CRD, "identity", "team", "v1alpha1")
        self.assertEqual(direct["metadata"]["uid"], result.uid)
        self.assertEqual(direct["metadata"]["resourceVersion"], result.resource_version)
        self.assertEqual(direct["spec"]["replicas"], 2)
        self.assertEqual(alpha["spec"]["desc"], "alpha-identity")
        self.assertEqual(alpha["spec"]["note"], "note-1")

    def test_stale_rv_is_rejected_and_does_not_advance(self):
        result = self.server.write_object(WIDGET_CRD, widget_object("v1", "cas", 1, "cas"), requested_version="v1")
        current = int(result.resource_version)
        before = self.server.storage.current_resource_version
        with self.assertRaises(StaleResourceVersionError):
            self.server.write_object(
                WIDGET_CRD, widget_object("v1", "cas", 9, "cas"), requested_version="v1", expected_rv=current - 1
            )
        self.assertEqual(self.server.storage.current_resource_version, before)
        got = self.server.get(WIDGET_CRD, "cas", "cas", "v1")
        self.assertEqual(got["spec"]["replicas"], 2)

    def test_pagination_uses_snapshot_schema_and_single_rv(self):
        names = [f"page-{index:02d}" for index in range(7)]
        for index, name in enumerate(names):
            self.server.write_object(WIDGET_CRD, widget_object("v1", name, index, "pages"), requested_version="v1")

        collected = []
        page_rvs = set()
        token = None
        pages = 0
        while True:
            page = self.server.list(WIDGET_CRD, version="v1", namespace="pages", limit=3, continue_token=token)
            pages += 1
            page_rvs.add(page.resource_version)
            for item in page.items:
                self.assertEqual(item["apiVersion"], "example.com/v1")
                self.assertIsInstance(item["spec"]["replicas"], int)
                collected.append(item["metadata"]["name"])
            token = page.continue_token
            if token is None:
                break
        self.assertEqual(collected, names)
        self.assertEqual(pages, 3)
        self.assertEqual(len(page_rvs), 1)

    def test_cursor_expires_after_schema_epoch_change(self):
        for index in range(3):
            self.server.write_object(WIDGET_CRD, widget_object("v1", f"cursor-{index}", index, "cursor-ns"), requested_version="v1")
        first = self.server.list(WIDGET_CRD, version="v1", namespace="cursor-ns", limit=1)
        self.assertIsNotNone(first.continue_token)
        self.server.update_crd(widget_crd(v1_served=True, alpha_served=False, beta_served=True, storage_version="v1beta1"))
        with self.assertRaises(CursorExpiredError):
            self.server.list(WIDGET_CRD, version="v1", namespace="cursor-ns", limit=1, continue_token=first.continue_token)

    def test_watch_receives_monotonic_events(self):
        watch_id = self.server.watch(WIDGET_CRD, version="v1")
        rvs = []
        for index in range(3):
            result = self.server.write_object(WIDGET_CRD, widget_object("v1", f"watch-{index}", index, "watch-ns"), requested_version="v1")
            rvs.append(int(result.resource_version))
        events = self.server.poll_watch(watch_id)
        self.assertEqual([int(event["resourceVersion"]) for event in events], rvs)
        self.assertTrue(all(event["object"]["apiVersion"] == "example.com/v1" for event in events))
        self.server.close_watch(watch_id)

    def test_watch_buffer_overflow_is_explicit(self):
        server = build_safe_server(ResourceLimits(max_pending_watch_events=2, max_pending_watch_bytes=1_000_000))
        watch_id = server.watch(WIDGET_CRD, version="v1")
        for index in range(5):
            server.write_object(WIDGET_CRD, widget_object("v1", f"overflow-{index}", index, "watch-overflow"), requested_version="v1")
        with self.assertRaises(WatchOverflowError):
            server.poll_watch(watch_id)
        server.close_watch(watch_id)

    def test_batch_failure_is_atomic(self):
        requests = [{"object": widget_object("v1", f"batch-{index}", index, "batch")} for index in range(3)]
        requests[1]["object"]["spec"]["replicas"] = "invalid"
        with self.assertRaises(SchemaConflictError):
            self.server.write_batch(WIDGET_CRD, requests, requested_version="v1")
        self.assertEqual(self.server.storage.count(WIDGET_CRD), 0)

    def test_unaffected_crd_remains_usable(self):
        self.server.write_object(BACKUP_CRD, backup_object("backup-1", 0), requested_version="v1")
        self.server.write_object(WIDGET_CRD, widget_object("v1", "widget-chaos", 0, "other"), requested_version="v1")
        backup = self.server.get(BACKUP_CRD, "backup-1", "ops", "v1")
        self.assertEqual(backup["spec"]["sourceBucket"], "bucket-0")
        result = self.server.write_object(
            BACKUP_CRD, backup_object("backup-1", 3), requested_version="v1", expected_rv=backup["metadata"]["resourceVersion"]
        )
        self.assertEqual(result.object["spec"]["sourceBucket"], "bucket-3")

    def test_object_byte_budget_is_enforced_before_conversion(self):
        server = build_safe_server(ResourceLimits(max_object_bytes=128))
        obj = widget_object("v1", "too-large", 0, "budget")
        obj["metadata"]["annotations"] = {"large": "x" * 1000}
        with self.assertRaises(CapacityExceededError):
            server.write_object(WIDGET_CRD, obj, requested_version="v1")
        self.assertEqual(server.storage.count(WIDGET_CRD), 0)


if __name__ == "__main__":
    unittest.main()
