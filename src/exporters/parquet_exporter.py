"""
Creator: @Saket
Email: anshusaketsingh@gmail.com
"""

import json
import time
from datetime import datetime, timezone
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from .base import BaseExporter, get_temp_path, commit_with_backup
from ..core.utils import market_nav_date

METADATA_PARQUET_FILENAME = "MutualFund_Metadata.parquet"
HOLIDAY_PARQUET_FILENAME = "Indian_Sensex_Holiday.parquet"
MANIFEST_FILENAME = "manifest.json"


def _cast_large_strings(table: pa.Table) -> pa.Table:
    """Cast Arrow large_string columns to standard string for maximum BI tool compatibility."""
    fields = [
        pa.field(f.name, pa.string(), nullable=f.nullable) if pa.types.is_large_string(f.type) else f
        for f in table.schema
    ]
    return table.cast(pa.schema(fields))


class ParquetExporter(BaseExporter):
    """
    Exports star-schema Parquet files matching the 3-table BI data model:
      1. <filename> (Indian_MF_Analytics_NAV.parquet): Daily NAV fact table with date parts
      2. MutualFund_Metadata.parquet: Enriched fund metadata, returns, CAGR, SIP & XIRR
      3. Indian_Sensex_Holiday.parquet: Stock market trading holidays (when provided)
    """

    def export(self, metadata_df: pd.DataFrame, nav_df: pd.DataFrame, filename: str, holidays_df: pd.DataFrame = None) -> bool:
        nav_target = self.output_dir / filename
        meta_target = self.output_dir / METADATA_PARQUET_FILENAME
        holiday_target = self.output_dir / HOLIDAY_PARQUET_FILENAME

        temp_paths = []
        print(f"\nCreating star-schema Parquet files in: {self.output_dir}")
        t0 = time.time()

        try:
            # 1. Export MutualFund_Metadata
            if not metadata_df.empty:
                meta_temp = get_temp_path(meta_target)
                temp_paths.append(meta_temp)
                meta_out = metadata_df.copy()
                if "Scheme_Code" in meta_out.columns:
                    meta_out["Scheme_Code"] = meta_out["Scheme_Code"].astype(str)
                meta_table_pa = _cast_large_strings(pa.Table.from_pandas(meta_out, preserve_index=False))
                pq.write_table(meta_table_pa, str(meta_temp), compression="snappy")
                commit_with_backup(meta_temp, meta_target)
                print(f"  Exported {len(meta_out):,} metadata records -> {meta_target.name}")

            # 2. Export MutualFund_NAV (with date parts and numeric validation matching HyperExporter)
            if not nav_df.empty:
                nav_temp = get_temp_path(nav_target)
                temp_paths.append(nav_temp)

                unique_dates = nav_df["NAV_Date"].dropna().unique()
                parsed_unique = pd.to_datetime(unique_dates, format="%Y-%m-%d", errors="coerce")

                date_map = dict(zip(unique_dates, parsed_unique.date))
                year_map = dict(zip(unique_dates, parsed_unique.year.astype("Int32")))
                month_map = dict(zip(unique_dates, parsed_unique.month.astype("Int32")))
                day_map = dict(zip(unique_dates, parsed_unique.day.astype("Int32")))
                weekday_map = dict(zip(unique_dates, parsed_unique.day_name()))

                nav_numeric = pd.to_numeric(nav_df["NAV"], errors="coerce").to_numpy(dtype=np.float64, copy=False)
                valid_nav = np.where((nav_numeric > 0) & (nav_numeric < 10_000_000), nav_numeric, np.nan)

                nav_table_pa = pa.table({
                    "Scheme_Code": pa.array(nav_df["Scheme_Code"].astype(str), type=pa.string()),
                    "NAV_Date":    pa.array(nav_df["NAV_Date"].map(date_map), type=pa.date32()),
                    "NAV":         pa.array(valid_nav, type=pa.float64(), from_pandas=True),
                    "NAV_Year":    pa.array(nav_df["NAV_Date"].map(year_map), type=pa.int32()),
                    "NAV_Month":   pa.array(nav_df["NAV_Date"].map(month_map), type=pa.int32()),
                    "NAV_Day":     pa.array(nav_df["NAV_Date"].map(day_map), type=pa.int32()),
                    "NAV_Weekday": pa.array(nav_df["NAV_Date"].map(weekday_map), type=pa.string()),
                })
                pq.write_table(nav_table_pa, str(nav_temp), compression="snappy")
                commit_with_backup(nav_temp, nav_target)
                print(f"  Exported {len(nav_df):,} NAV records -> {nav_target.name}")

            # 3. Export Indian_Sensex_Holiday if provided
            if holidays_df is not None and not holidays_df.empty:
                hol_temp = get_temp_path(holiday_target)
                temp_paths.append(hol_temp)
                hol_out = holidays_df.copy()
                if "Sensex_Holiday_Date" in hol_out.columns:
                    hol_dates = pd.to_datetime(hol_out["Sensex_Holiday_Date"], errors="coerce").dt.date
                    hol_out["Sensex_Holiday_Date"] = hol_dates
                hol_table_pa = _cast_large_strings(pa.Table.from_pandas(hol_out, preserve_index=False))
                if "Sensex_Holiday_Date" in hol_table_pa.schema.names:
                    idx = hol_table_pa.schema.get_field_index("Sensex_Holiday_Date")
                    hol_table_pa = hol_table_pa.set_column(
                        idx,
                        "Sensex_Holiday_Date",
                        pa.array(hol_out["Sensex_Holiday_Date"], type=pa.date32()),
                    )
                pq.write_table(hol_table_pa, str(hol_temp), compression="snappy")
                commit_with_backup(hol_temp, holiday_target)
                print(f"  Exported {len(hol_out):,} holiday records -> {holiday_target.name}")

            # 4. Write lightweight manifest.json for downstream apps (e.g. Flask / Power BI) to detect updates
            manifest_target = self.output_dir / MANIFEST_FILENAME
            manifest_temp = get_temp_path(manifest_target)
            temp_paths.append(manifest_temp)
            latest_nav_date = None
            if not nav_df.empty and "NAV_Date" in nav_df.columns:
                scheme_dates = (
                    nav_df.dropna(subset=["NAV_Date"])
                    .groupby("Scheme_Code")["NAV_Date"]
                    .max()
                )
                latest_nav_date = market_nav_date(scheme_dates.astype(str))
            manifest = {
                "updated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "latest_nav_date": latest_nav_date,
                "files": {
                    "nav": {
                        "filename": nav_target.name,
                        "rows": int(len(nav_df)),
                    },
                    "metadata": {
                        "filename": meta_target.name,
                        "rows": int(len(metadata_df)),
                    },
                    "holidays": {
                        "filename": holiday_target.name,
                        "rows": int(len(holidays_df)) if holidays_df is not None else 0,
                    },
                },
            }
            manifest_temp.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
            manifest_temp.replace(manifest_target)

            print(f"Parquet files ready in {time.time() - t0:.2f}s in: {self.output_dir}")
            return True
        except Exception as e:
            print(f"Error creating Parquet files: {e}")
            for tp in temp_paths:
                if tp.exists():
                    try:
                        tp.unlink()
                    except Exception:
                        pass
            return False
