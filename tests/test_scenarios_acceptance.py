import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from crd_conversion_validator.acceptance import run_acceptance
from crd_conversion_validator.scenarios import (
    run_campaign,
    run_canonical_scenario,
    run_concurrency,
    run_memory_pressure,
    run_naive,
    run_version_toggle_scenario,
)

ROOT = Path(__file__).resolve().parents[1]


class ScenarioTests(unittest.TestCase):
    def test_canonical_scenario_all_checks_pass(self):
        result = run_canonical_scenario()
        self.assertTrue(result["ok"], json.dumps(result["summary"], ensure_ascii=False, indent=2))
        self.assertEqual(result["summary"]["failed"], 0)
        self.assertGreaterEqual(result["summary"]["total"], 49)

    def test_naive_reproduces_all_primary_failures(self):
        result = run_naive()
        violations = result["violations"]
        self.assertGreaterEqual(violations["default_loss"], 1)
        self.assertGreaterEqual(violations["nullable_loss"], 1)
        self.assertGreaterEqual(violations["status_loss"], 1)
        self.assertGreaterEqual(violations["unknown_field_loss"], 1)
        self.assertGreaterEqual(violations["replica_type_divergence"], 6)
        self.assertGreaterEqual(violations["mixed_schema_pages"], 3)
        self.assertEqual(violations["partial_persisted_batches"], 1)
        self.assertEqual(violations["objects_persisted_after_failure"], 2)
        self.assertGreaterEqual(violations["resource_version_regressions"], 1)
        self.assertGreaterEqual(violations["watch_schema_flaps"], 2)

    def test_simultaneous_version_toggle(self):
        result = run_version_toggle_scenario()
        self.assertTrue(result["ok"], json.dumps(result["summary"], ensure_ascii=False, indent=2))
        self.assertEqual(result["summary"]["failed"], 0)

    def test_small_campaign_meets_slo_and_reads_all(self):
        result = run_campaign(load=60)
        self.assertTrue(result["passes_slo"])
        self.assertEqual(result["successful_writes"], 60)
        self.assertGreaterEqual(result["success_rate"], 0.999)
        self.assertEqual(result["listed_objects"], 60)
        self.assertEqual(result["read_schema_bad"], 0)

    def test_small_concurrency(self):
        result = run_concurrency(threads=4, per_thread=5)
        self.assertTrue(result["ok"])
        self.assertEqual(result["accepted"], 20)
        self.assertEqual(result["unique_resource_versions"], 20)

    def test_memory_pressure_caps(self):
        result = run_memory_pressure()
        self.assertTrue(result["ok"], json.dumps(result, ensure_ascii=False, indent=2, default=str))
        self.assertLessEqual(result["failed_objects"]["retained"], 8)
        self.assertLessEqual(result["list_cursors"]["retained"], 4)
        self.assertTrue(result["watchers"]["cap_reached"])
        self.assertTrue(result["watch_overflow"])

    def test_acceptance_writes_pass_summary_in_temp_dir(self):
        with tempfile.TemporaryDirectory() as tmp:
            summary = run_acceptance(tmp, load=40)
            self.assertEqual(summary["verdict"], "PASS", summary["failed_gates"])
            self.assertEqual(summary["summary"]["failed_gates"], 0)
            self.assertTrue((Path(tmp) / "acceptance-summary.json").exists())
            self.assertTrue((Path(tmp) / "crd-conversion-report.json").exists())

    def test_quickstart_script_exits_zero(self):
        completed = subprocess.run(
            [sys.executable, str(ROOT / "examples" / "quickstart.py")],
            cwd=ROOT,
            check=False,
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(completed.returncode, 0, completed.stdout + completed.stderr)
        self.assertIn("safe verdict: PASS", completed.stdout)


if __name__ == "__main__":
    unittest.main()
