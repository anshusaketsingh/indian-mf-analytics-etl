#!/usr/bin/env python3
"""Exit 0 when a NAV/metadata cache or release seed looks complete enough to publish."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
sys.path.append(str(ROOT))

from src.core.utils import market_nav_date  # noqa: E402


def _history_ok(nav_path: Path) -> bool:
    if not nav_path.exists() or nav_path.stat().st_size == 0:
        print(f"NAV file missing: {nav_path}")
        return False
    nav = pd.read_parquet(nav_path, columns=["Scheme_Code", "NAV_Date"])
    if nav.empty:
        print("NAV file is empty.")
        return False
    nav = nav.copy()
    nav["Scheme_Code"] = nav["Scheme_Code"].astype(str)
    nav["NAV_Date"] = nav["NAV_Date"].astype(str)
    latest_by_scheme = nav.groupby("Scheme_Code")["NAV_Date"].max()
    market = market_nav_date(latest_by_scheme)
    recent_codes = set(latest_by_scheme[latest_by_scheme >= market].index) if market else set()
    counts = nav["Scheme_Code"].value_counts()
    recent_counts = pd.Series([int(counts.get(code, 0)) for code in recent_codes], dtype="int64")
    median_rows = float(recent_counts.median()) if not recent_counts.empty else 0.0
    print(
        f"{nav_path}: market {market}, latest {nav['NAV_Date'].max()}, "
        f"current schemes {len(recent_codes):,}, median rows {median_rows:.0f}"
    )
    return median_rows >= 800


def _metadata_frame(meta_path: Path) -> pd.DataFrame:
    meta = pd.read_parquet(meta_path)
    if {"Investment_Plan", "Plan_Type", "Scheme_Start_Date"}.issubset(meta.columns):
        return meta
    if "processed_metadata" not in meta.columns:
        raise SystemExit(f"{meta_path} is missing metadata label columns.")
    rows = []
    for raw in meta["processed_metadata"]:
        rec = json.loads(raw) if isinstance(raw, str) else (raw or {})
        rows.append(
            {
                "Investment_Plan": rec.get("Investment_Plan"),
                "Plan_Type": rec.get("Plan_Type"),
                "Scheme_Start_Date": rec.get("Scheme_Start_Date"),
            }
        )
    return pd.DataFrame(rows)


def _labels_ok(meta_path: Path) -> bool:
    if not meta_path.exists() or meta_path.stat().st_size == 0:
        print(f"Metadata file missing: {meta_path}")
        return False
    meta = _metadata_frame(meta_path)
    labeled_share = float(meta["Investment_Plan"].isin(["Direct", "Regular", "ETF"]).mean())
    growth_share = float((meta["Plan_Type"] == "Growth").mean())
    start_ok = meta["Scheme_Start_Date"].notna() & ~meta["Scheme_Start_Date"].astype(str).str.strip().isin(
        ["", "None", "nan", "NaT"]
    )
    start_coverage = float(start_ok.mean())
    print(
        f"{meta_path}: Direct/Regular/ETF {labeled_share:.1%}, Growth {growth_share:.1%}, "
        f"start dates {start_coverage:.1%}"
    )
    return labeled_share >= 0.40 and growth_share >= 0.28 and start_coverage >= 0.90


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--nav", required=True)
    parser.add_argument("--metadata", required=True)
    args = parser.parse_args()
    ok = _history_ok(Path(args.nav)) and _labels_ok(Path(args.metadata))
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
