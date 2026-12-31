#!/usr/bin/env python3
"""Seed the incremental ETL cache from a previously published latest-data release."""

from __future__ import annotations

import argparse
import json
from datetime import datetime
from pathlib import Path

import pandas as pd

BASE_METADATA_COLS = [
    "Scheme_Code",
    "Mutual_Fund_Name",
    "Raw_Scheme_Name",
    "Fund_House",
    "Scheme_Type",
    "Scheme_Category",
    "Fund_Category",
    "Plan_Type",
    "Investment_Plan",
    "Scheme_Start_Date",
    "Scheme_Start_Date_Info",
    "Last_Updated",
    "Asset_Class",
    "Current_NAV",
]


def _iso_date(value) -> str | None:
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None
    if hasattr(value, "strftime"):
        return value.strftime("%Y-%m-%d")
    text = str(value).strip()
    return text[:10] if len(text) >= 10 else None


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--release-dir", required=True)
    parser.add_argument("--data-dir", default="data")
    args = parser.parse_args()

    release_dir = Path(args.release_dir)
    data_dir = Path(args.data_dir)
    data_dir.mkdir(parents=True, exist_ok=True)

    nav_path = release_dir / "Indian_MF_Analytics_NAV.parquet"
    meta_path = release_dir / "MutualFund_Metadata.parquet"
    if not nav_path.exists() or not meta_path.exists():
        raise SystemExit("Release seed files are missing.")

    nav_df = pd.read_parquet(nav_path, columns=["Scheme_Code", "NAV_Date", "NAV"])
    nav_df["Scheme_Code"] = nav_df["Scheme_Code"].astype(str)
    nav_df["NAV_Date"] = pd.to_datetime(nav_df["NAV_Date"], errors="coerce").dt.strftime("%Y-%m-%d")
    nav_df["NAV"] = pd.to_numeric(nav_df["NAV"], errors="coerce")
    nav_df = nav_df.dropna(subset=["Scheme_Code", "NAV_Date", "NAV"])
    nav_df.to_parquet(data_dir / "nav_data_cache.parquet", engine="pyarrow", compression="snappy", index=False)

    meta_df = pd.read_parquet(meta_path)
    keep_cols = [col for col in BASE_METADATA_COLS if col in meta_df.columns]
    meta_df = meta_df[keep_cols].copy()
    meta_df["Scheme_Code"] = meta_df["Scheme_Code"].astype(str)

    cache_rows = []
    for rec in meta_df.to_dict(orient="records"):
        processed = {k: (None if pd.isna(v) else v) for k, v in rec.items()}
        cache_rows.append(
            {
                "Scheme_Code": processed["Scheme_Code"],
                "raw_details": json.dumps({}),
                "raw_quote": json.dumps({}),
                "processed_metadata": json.dumps(processed, default=str),
            }
        )
    pd.DataFrame(cache_rows).to_parquet(
        data_dir / "scheme_metadata_cache.parquet",
        engine="pyarrow",
        compression="snappy",
        index=False,
    )

    nav_meta = {
        "last_updated": datetime.now().isoformat(),
        "schemes_cached": int(nav_df["Scheme_Code"].nunique()),
        "total_records": int(len(nav_df)),
        "cache_policy": "parquet_accumulative",
        "oldest_synced_date": str(nav_df["NAV_Date"].min()),
    }
    (data_dir / "nav_cache_metadata.json").write_text(json.dumps(nav_meta, indent=2), encoding="utf-8")
    scheme_meta = {
        "last_updated": datetime.now().isoformat(),
        "schemes_cached": int(len(cache_rows)),
        "cache_policy": "parquet_snapshot",
    }
    (data_dir / "scheme_cache_metadata.json").write_text(json.dumps(scheme_meta, indent=2), encoding="utf-8")
    print(
        f"Seeded cache from release: {nav_meta['total_records']:,} NAV rows, "
        f"{scheme_meta['schemes_cached']:,} schemes, latest {nav_df['NAV_Date'].max()}"
    )


if __name__ == "__main__":
    main()
