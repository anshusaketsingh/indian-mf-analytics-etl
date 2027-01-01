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
from src.core.utils import market_nav_date  # noqa: E402


def main() -> None:
    output_dir = Path(sys.argv[1] if len(sys.argv) > 1 else "output")
    manifest_path = output_dir / "manifest.json"
    meta_path = output_dir / "MutualFund_Metadata.parquet"
    if not manifest_path.exists() or not meta_path.exists():
        raise SystemExit("ETL outputs are missing; cannot verify freshness.")

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    meta = pd.read_parquet(
        meta_path,
        columns=["Scheme_Code", "Current_NAV_Date", "Scheme_Start_Date", "Investment_Plan", "Plan_Type"],
    )
    nav_path = output_dir / "Indian_MF_Analytics_NAV.parquet"
    output_dates = meta["Current_NAV_Date"].dropna().astype(str)
    output_latest = str(output_dates.max()) if not output_dates.empty else ""
    output_market = market_nav_date(output_dates)
    manifest_latest = str(manifest.get("latest_nav_date") or "")

    amfi_schemes, amfi_latest = MftoolWrapper().get_amfi_nav_all()
    amfi_market = market_nav_date(info.get("date") for info in amfi_schemes.values())
    print(f"AMFI latest NAV date: {amfi_latest}")
    print(f"AMFI market NAV date: {amfi_market}")
    print(f"Output metadata latest NAV date: {output_latest}")
    print(f"Output metadata market NAV date: {output_market}")
    print(f"Manifest latest NAV date: {manifest_latest}")

    if not amfi_market:
        raise SystemExit("Could not determine AMFI market NAV date.")
    if not output_market or output_market < amfi_market:
        raise SystemExit(
            f"ETL output is stale: metadata market NAV {output_market} is behind AMFI {amfi_market}."
        )

    recent = meta[meta["Current_NAV_Date"].astype(str) >= amfi_market].copy()
    if recent.empty:
        raise SystemExit("ETL output has no schemes on the latest AMFI market NAV date.")
    start_ok = recent["Scheme_Start_Date"].notna() & ~recent["Scheme_Start_Date"].astype(str).str.strip().isin(
        ["", "None", "nan", "NaT"]
    )
    start_coverage = float(start_ok.mean())
    print(f"Start-date coverage for latest-NAV schemes: {start_coverage:.1%} ({int(start_ok.sum()):,}/{len(recent):,})")
    if start_coverage < 0.90:
        raise SystemExit(
            "ETL metadata is incomplete: fewer than 90% of current schemes have a start date. "
            "The dashboard hides funds with unknown age."
        )

    if not nav_path.exists():
        raise SystemExit("NAV parquet is missing; cannot verify history coverage.")
    nav = pd.read_parquet(nav_path, columns=["Scheme_Code"])
    counts = nav["Scheme_Code"].astype(str).value_counts()
    recent_counts = recent["Scheme_Code"].astype(str).map(counts).fillna(0)
    median_rows = float(recent_counts.median())
    print(f"Median NAV rows for latest-NAV schemes: {median_rows:.0f}")
    if median_rows < 800:
        raise SystemExit(
            f"ETL NAV history is incomplete: median history is {median_rows:.0f} rows for current schemes."
        )

    labeled_share = float(meta["Investment_Plan"].isin(["Direct", "Regular", "ETF"]).mean())
    growth_share = float((meta["Plan_Type"] == "Growth").mean())
    print(f"Plan-label coverage: Direct/Regular/ETF {labeled_share:.1%}, Growth {growth_share:.1%}")
    if labeled_share < 0.40 or growth_share < 0.28:
        raise SystemExit(
            "ETL metadata lost Direct/Growth labels. AMFI Plan/Option fields are blank for many schemes."
        )


if __name__ == "__main__":
    main()
