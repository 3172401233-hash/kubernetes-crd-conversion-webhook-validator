import unittest

from crd_conversion_validator.clock import LogicalClock
from crd_conversion_validator.config import ResourceLimits
from crd_conversion_validator.errors import CertificateError, ConversionWebhookUnavailableError, StaleWebhookCacheError
from crd_conversion_validator.schema import default_registry
from crd_conversion_validator.scenarios import WIDGET_CRD, build_safe_server, widget_object
from crd_conversion_validator.webhook import CertificateBundle, CertificateTrustStore, WebhookReplica


class CertificateAndRouterTests(unittest.TestCase):
    def test_trust_store_validates_fingerprint_and_window(self):
        cert = CertificateBundle("c1", "sha256:abc", "s1", 100, 1000)
        trust = CertificateTrustStore()
        with self.assertRaises(CertificateError):
            trust.verify(cert, 200)
        trust.trust(cert)
        trust.verify(cert, 200)
        with self.assertRaises(CertificateError):
            trust.verify(cert, 1000)

    def test_router_uses_current_replica_and_caches_plan(self):
        server = build_safe_server(ResourceLimits(max_version_cache_entries=4))
        obj = widget_object("v1", "router-ok", 1, "webhook")
        outcome = server.router.convert(WIDGET_CRD, obj, "v1", "v1beta1")
        self.assertEqual(outcome.object["apiVersion"], "example.com/v1beta1")
        self.assertGreaterEqual(server.router.version_cache.stats()["hits"] + server.router.version_cache.stats()["misses"], 1)
        self.assertLessEqual(len(server.router.version_cache._cache), 4)

    def test_stale_replica_is_skipped_in_favor_of_current(self):
        server = build_safe_server()
        good_cert = server.fleet.replicas[0].certificate
        stale = WebhookReplica("stale", good_cert, schema_epoch=0)
        server.fleet.replicas.insert(0, stale)
        result = server.write_object(WIDGET_CRD, widget_object("v1", "route", 2, "webhook"), requested_version="v1")
        self.assertTrue(result.resource_version)
        codes = [item.get("code") for item in server.router.attempts if item.get("result") == "transient_failure"]
        self.assertIn(StaleWebhookCacheError.code, codes)

    def test_all_replicas_unhealthy_raises_explicit_error(self):
        server = build_safe_server()
        for replica in server.fleet.replicas:
            replica.healthy = False
        with self.assertRaises(ConversionWebhookUnavailableError):
            server.router.convert(WIDGET_CRD, widget_object("v1", "down"), "v1", "v1beta1")

    def test_untrusted_certificate_fails_closed(self):
        from crd_conversion_validator.server import CRDAPIServer

        api = CRDAPIServer(default_registry(), ResourceLimits(), LogicalClock(0))
        bad = CertificateBundle("bad", "sha256:bad", "s", 0, 10_000)
        api.fleet.add(WebhookReplica("bad", bad, schema_epoch=1))
        with self.assertRaises(CertificateError):
            api.write_object(WIDGET_CRD, widget_object("v1", "bad-cert", 0), requested_version="v1")
        self.assertEqual(api.storage.count(WIDGET_CRD), 0)


if __name__ == "__main__":
    unittest.main()
