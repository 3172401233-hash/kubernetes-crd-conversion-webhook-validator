#!/usr/bin/env python3
"""Root wrapper for ``python3 run_validator.py ...``."""

from crd_conversion_validator.cli import main

if __name__ == "__main__":
    raise SystemExit(main())
