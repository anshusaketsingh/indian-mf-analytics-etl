#!/usr/bin/env python3
"""Fail CI if published ETL outputs lag the live AMFI NAV snapshot."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
sys.path.append(str(ROOT))

from src.core.api import MftoolWrapper  # noqa: E402


def main() -> None:
    output_dir = Path(sys.argv[1] if len(sys.argv) > 1 else "output")
    manifest_path = output_dir / "manifest.json"
    meta_path = output_dir / "MutualFund_Metadata.parquet"
    if not manifest_path.exists() or not meta_path.exists():
        raise SystemExit("ETL outputs are missing; cannot verify freshness.")

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    meta = pd.read_parquet(meta_path, columns=["Current_NAV_Date"])
    output_latest = str(meta["Current_NAV_Date"].dropna().astype(str).max())
    manifest_latest = str(manifest.get("latest_nav_date") or "")

    _, amfi_latest = MftoolWrapper().get_amfi_nav_all()
    print(f"AMFI latest NAV date: {amfi_latest}")
    print(f"Output metadata latest NAV date: {output_latest}")
    print(f"Manifest latest NAV date: {manifest_latest}")

    if not amfi_latest:
        raise SystemExit("Could not determine AMFI latest NAV date.")
    if output_latest < amfi_latest:
        raise SystemExit(
            f"ETL output is stale: metadata latest NAV {output_latest} is behind AMFI {amfi_latest}."
        )


if __name__ == "__main__":
    main()
