#!/usr/bin/env python3
"""Minimal deterministic quickstart for the CRD conversion validator."""

from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from crd_conversion_validator.scenarios import run_canonical_scenario, run_naive  # noqa: E402


def main() -> int:
    canonical = run_canonical_scenario()
    naive = run_naive()
    rotation = canonical["convergence"]["rotation"]
    cache = canonical["convergence"]["cache_convergence"]
    migration = canonical["convergence"]["migration"]

    print("safe verdict:", "PASS" if canonical["ok"] else "FAIL")
    print(
        "canonical checks:",
        f"{canonical['summary']['passed']}/{canonical['summary']['total']}",
    )
    print(
        "convergence ms:",
        f"cert/cache={rotation['elapsed_ms']}",
        f"schema-cache={cache['elapsed_ms']}",
        "deadline=2000",
    )
    print(
        "migration:",
        f"{migration['migrated']}/{migration['total']} migrated",
        f"failed={migration['failed']}",
        migration["status"],
    )
    print("naive reproduction:")
    print(json.dumps(naive["violations"], ensure_ascii=False, sort_keys=True, indent=2))
    return 0 if canonical["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
