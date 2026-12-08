#!/usr/bin/env python3
"""Spark / CLI job entrypoint for EXP-001 (Raw JSON vs Parquet/Iceberg storage and scan benchmark)."""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from gh_ecosystem.bench_storage_scan import main

if __name__ == "__main__":
    raise SystemExit(main())
