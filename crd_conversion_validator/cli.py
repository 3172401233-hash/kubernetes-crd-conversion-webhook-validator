"""Command line entry point for the CRD conversion validator."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Sequence

from .acceptance import run_acceptance
from .scenarios import run_all_scenarios, run_campaign, run_canonical_scenario, run_concurrency, run_memory_pressure, run_naive


def _print_json(value: object) -> None:
    print(json.dumps(value, ensure_ascii=False, indent=2, default=str))


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="crd-conversion-validator",
        description="Deterministic Kubernetes CRD conversion consistency validator",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    acceptance = subparsers.add_parser("acceptance", help="run all acceptance gates and write reports")
    acceptance.add_argument("--artifacts-dir", default="artifacts")
    acceptance.add_argument("--seed", type=int, default=82292)
    acceptance.add_argument("--load", type=int, default=None, help="campaign object count (default 1200)")

    run = subparsers.add_parser("run", help="run one deterministic scenario")
    run.add_argument(
        "--scenario",
        required=True,
        choices=["canonical", "naive", "campaign", "concurrency", "pressure", "all"],
    )
    run.add_argument("--load", type=int, default=None)
    run.add_argument("--seed", type=int, default=82292)

    subparsers.add_parser("pressure", help="run memory and watch buffer pressure probes")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "acceptance":
        summary = run_acceptance(args.artifacts_dir, seed=args.seed, load=args.load)
        _print_json(summary)
        print(
            f"{summary['verdict']}: {summary['summary']['passed_gates']}/{summary['summary']['total_gates']} gates passed; "
            f"canonical checks {summary['summary']['canonical_checks']['passed']}/{summary['summary']['canonical_checks']['total']}; "
            f"conversion success rate {summary['summary']['campaign_success_rate']:.6f}"
        )
        return 0 if summary["verdict"] == "PASS" else 1

    if args.command == "pressure":
        _print_json(run_memory_pressure())
        return 0

    if args.command == "run":
        if args.scenario == "canonical":
            result = run_canonical_scenario()
        elif args.scenario == "naive":
            result = run_naive()
        elif args.scenario == "campaign":
            result = run_campaign(load=args.load, seed=args.seed)
        elif args.scenario == "concurrency":
            result = run_concurrency()
        elif args.scenario == "pressure":
            result = run_memory_pressure()
        else:
            result = run_all_scenarios(campaign_load=args.load, seed=args.seed)
        _print_json(result)
        if args.scenario == "canonical" and not result.get("ok", False):
            return 1
        if args.scenario == "pressure" and not result.get("ok", False):
            return 1
        if args.scenario == "concurrency" and not result.get("ok", False):
            return 1
        return 0

    parser.error(f"unknown command: {args.command}")
    return 2


if __name__ == "__main__":
    sys.exit(main())
