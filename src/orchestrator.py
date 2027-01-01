"""
Creator: @Saket
Email: anshusaketsingh@gmail.com
"""

import time
import numpy as np
import pandas as pd

from .core.api import MftoolWrapper
from .core.cache import CacheManager
from .core.fetchers import MetadataFetcher, NavFetcher
from .exporters import CSVExporter, ParquetExporter, SQLiteExporter, HyperExporter

STANDARD_OUTPUT_BASENAME = "Indian_MF_Analytics_NAV"


class DataPipeline:
    def __init__(self, max_workers: int = 30, api_delay: float = 0.0, data_dir: str = "data", output_dir: str = "output"):
        self.api = MftoolWrapper(api_delay=api_delay, max_workers=max_workers)
        self.cache = CacheManager(data_dir=data_dir)
        self.metadata_fetcher = MetadataFetcher(self.api, self.cache, max_workers)
        self.nav_fetcher = NavFetcher(self.api, self.cache, max_workers)

        self.output_dir = output_dir

        self.exporters = {
            "csv": CSVExporter(output_dir),
            "parquet": ParquetExporter(output_dir),
            "sqlite": SQLiteExporter(output_dir),
            "hyper": HyperExporter(output_dir),
        }

    def run(
        self,
        start_date=None,
        end_date=None,
        output_formats=["parquet"],
        progress_callback=None,
        holidays_df=None,
        refresh_mode="Partial Refresh",
        cache_freshness_hours=3,
    ) -> bool:
        print("======================================================================")
        print("INDIAN MUTUAL FUND ANALYTICS ETL PIPELINE")
        print("======================================================================")

        start_time = time.time()

        if refresh_mode == "Full Refresh":
            print("Full Refresh selected: Wiping all cached data before extraction...")
            self.cache.clear_all()

        t_meta = time.time()
        metadata_df = self.metadata_fetcher.get_metadata(
            progress_callback=progress_callback,
            refresh_mode=refresh_mode,
        )
        if metadata_df.empty:
            print("No metadata found.")
            return False
        print(f"Metadata ready ({len(metadata_df):,} funds) in {time.time() - t_meta:.2f}s")

        scheme_codes = metadata_df["Scheme_Code"].tolist()

        t_nav = time.time()
        nav_df = self.nav_fetcher.get_daily_nav(
            scheme_codes,
            start_date,
            end_date,
            progress_callback=progress_callback,
            refresh_mode=refresh_mode,
            cache_freshness_hours=cache_freshness_hours,
            newly_discovered_codes=self.metadata_fetcher.newly_discovered_codes,
        )
        print(f"NAV ready ({len(nav_df):,} rows) in {time.time() - t_nav:.2f}s")

        # Enrich metadata using the FULL history from the cache, independent of the user's start_date filter
        full_history_df = self.nav_fetcher.cache.nav_cache_df
        if not full_history_df.empty:
            metadata_df = self._fill_missing_start_dates(metadata_df, full_history_df)
            t_enrich = time.time()
            metadata_df = self._enrich_metadata(metadata_df, full_history_df)
            print(f"Metadata enriched (returns, CAGR, SIP & XIRR) in {time.time() - t_enrich:.2f}s")

        print("\n======================================================================")
        print("EXPORTING DATA")
        print("======================================================================")
        if nav_df.empty:
            print("Warning: No NAV data found for the specified period.")
            return False

        # Standard filename so reporting apps (Tableau / Power BI) always pick up the latest file,
        # while the exporter rotates the prior run to `<name>_backup.<ext>`.
        base_name = STANDARD_OUTPUT_BASENAME

        export_ok = True
        for fmt in set(f.lower().strip() for f in output_formats):
            if fmt in self.exporters:
                if not self.exporters[fmt].export(metadata_df, nav_df, f"{base_name}.{fmt}", holidays_df):
                    export_ok = False
            else:
                print(f"Warning: Unknown format '{fmt}' requested.")
                export_ok = False

        elapsed = time.time() - start_time
        print("\n======================================================================")
        print(f"PIPELINE COMPLETE in {elapsed:.1f}s")
        print("======================================================================")
        return export_ok

    def _fill_missing_start_dates(self, metadata_df: pd.DataFrame, nav_df: pd.DataFrame) -> pd.DataFrame:
        """Use the earliest cached NAV date when scheme metadata has no start date."""
        if metadata_df.empty or nav_df.empty or "Scheme_Start_Date" not in metadata_df.columns:
            return metadata_df

        start = metadata_df["Scheme_Start_Date"]
        missing = start.isna() | start.astype(str).str.strip().isin(["", "None", "nan", "NaT"])
        if not missing.any():
            return metadata_df

        history = nav_df.loc[:, ["Scheme_Code", "NAV_Date"]].copy()
        history["Scheme_Code"] = history["Scheme_Code"].astype(str)
        first_nav = history.groupby("Scheme_Code", sort=False)["NAV_Date"].min()

        filled = metadata_df.copy()
        filled["Scheme_Code"] = filled["Scheme_Code"].astype(str)
        filled.loc[missing, "Scheme_Start_Date"] = filled.loc[missing, "Scheme_Code"].map(first_nav)
        recovered = int(missing.sum() - filled["Scheme_Start_Date"].isna().sum())
        print(f"Filled {recovered:,} missing scheme start dates from NAV history.")

        for rec in filled.loc[missing, ["Scheme_Code", "Scheme_Start_Date"]].to_dict(orient="records"):
            code = str(rec["Scheme_Code"])
            cached = self.cache.get_cached_metadata(code)
            if not cached or not cached.get("processed_metadata") or not rec.get("Scheme_Start_Date"):
                continue
            processed = dict(cached["processed_metadata"])
            processed["Scheme_Start_Date"] = rec["Scheme_Start_Date"]
            self.cache.update_metadata_cache(
                code,
                cached.get("raw_details") or {},
                cached.get("raw_quote") or {},
                processed,
            )
        self.cache.save_metadata_cache()
        return filled

    def _enrich_metadata(self, metadata_df: pd.DataFrame, nav_df: pd.DataFrame) -> pd.DataFrame:
        # Filter NAV data to only the schemes present in metadata_df to save memory
        scheme_codes = set(metadata_df["Scheme_Code"].unique())
        nav_asof = nav_df.loc[nav_df["Scheme_Code"].isin(scheme_codes), ["Scheme_Code", "NAV_Date", "NAV"]].copy()

        # Ensure NAV is numeric
        nav_asof["NAV"] = pd.to_numeric(nav_asof["NAV"], errors="coerce")

        # Fast datetime conversion using mapping on unique dates
        unique_dates = nav_asof["NAV_Date"].dropna().unique()
        date_map = pd.Series(pd.to_datetime(unique_dates, format="%Y-%m-%d"), index=unique_dates)
        nav_asof["NAV_Date_dt"] = nav_asof["NAV_Date"].map(date_map)

        # Drop rows with unparseable dates and sort once by NAV_Date_dt for merge_asof
        nav_asof = nav_asof.dropna(subset=["NAV_Date_dt"]).sort_values("NAV_Date_dt", kind="mergesort")

        # Get the latest NAV for each fund
        latest_navs = nav_asof.groupby("Scheme_Code", sort=False).tail(1).copy()
        latest_navs = latest_navs.rename(columns={"NAV": "Current_NAV_Value", "NAV_Date_dt": "Current_NAV_Date_dt"})
        latest_navs["Current_NAV_Date"] = latest_navs["Current_NAV_Date_dt"].dt.strftime("%Y-%m-%d")

        intervals = [
            ("1_Month", pd.DateOffset(months=1)),
            ("3_Month", pd.DateOffset(months=3)),
            ("6_Month", pd.DateOffset(months=6)),
            ("1_Year", pd.DateOffset(years=1)),
            ("3_Year", pd.DateOffset(years=3)),
            ("5_Year", pd.DateOffset(years=5)),
            ("10_Year", pd.DateOffset(years=10)),
            ("20_Year", pd.DateOffset(years=20)),
        ]

        # Drop the placeholder Current_NAV if it exists to avoid _x and _y suffixing
        if "Current_NAV" in metadata_df.columns:
            metadata_df = metadata_df.drop(columns=["Current_NAV"])

        # Merge latest NAV data
        metadata_df = metadata_df.merge(
            latest_navs[["Scheme_Code", "Current_NAV_Value", "Current_NAV_Date"]],
            on="Scheme_Code",
            how="left",
        )
        metadata_df = metadata_df.rename(columns={"Current_NAV_Value": "Current_NAV"})

        # --- Batched Historical Interval Lookups (1 merge_asof instead of 8!) ---
        unique_latest_dates = latest_navs["Current_NAV_Date_dt"].unique()
        interval_date_rows = []
        for prefix, offset in intervals:
            for u_date in unique_latest_dates:
                interval_date_rows.append((u_date, prefix, u_date - offset))
        interval_date_df = pd.DataFrame(
            interval_date_rows,
            columns=["Current_NAV_Date_dt", "Prefix", "Target_Date"],
        )

        interval_grid = (
            latest_navs[["Scheme_Code", "Current_NAV_Date_dt"]]
            .merge(interval_date_df, on="Current_NAV_Date_dt")
            .sort_values("Target_Date", kind="mergesort")
        )

        interval_merged = pd.merge_asof(
            interval_grid,
            nav_asof[["Scheme_Code", "NAV_Date_dt", "NAV"]],
            left_on="Target_Date",
            right_on="NAV_Date_dt",
            by="Scheme_Code",
            direction="backward",
        )
        interval_merged["Ago_Date_Str"] = interval_merged["NAV_Date_dt"].dt.strftime("%Y-%m-%d")

        for prefix, _ in intervals:
            sub = interval_merged.loc[
                interval_merged["Prefix"] == prefix,
                ["Scheme_Code", "Ago_Date_Str", "NAV"],
            ].rename(columns={"Ago_Date_Str": f"{prefix}_Ago_Date", "NAV": f"{prefix}_Ago_NAV"})

            metadata_df = metadata_df.merge(sub, on="Scheme_Code", how="left")

            # Calculate Return Percentage
            metadata_df[f"{prefix}_Return_Pct"] = (
                (metadata_df["Current_NAV"] - metadata_df[f"{prefix}_Ago_NAV"])
                / metadata_df[f"{prefix}_Ago_NAV"]
            ) * 100

            # Calculate CAGR for periods >= 1 Year
            if "Year" in prefix:
                years = int(prefix.split("_")[0])
                metadata_df[f"{prefix}_CAGR_Pct"] = (
                    (metadata_df["Current_NAV"] / metadata_df[f"{prefix}_Ago_NAV"]) ** (1 / years) - 1
                ) * 100

        del interval_grid, interval_merged

        # --- Vectorized SIP & XIRR Calculation ---
        sip_amount = 10000.0
        sip_intervals = [
            ("1_Year", 12), ("3_Year", 36), ("5_Year", 60),
            ("10_Year", 120), ("20_Year", 240),
        ]

        # Build target dates for all unique latest dates x 240 months
        target_rows = [
            (u_date, m, u_date - pd.DateOffset(months=m))
            for u_date in unique_latest_dates
            for m in range(1, 241)
        ]
        target_df = pd.DataFrame(
            target_rows,
            columns=["Current_NAV_Date_dt", "Month_Offset", "Target_Date"],
        )

        sip_grid = (
            latest_navs[["Scheme_Code", "Current_NAV_Date_dt"]]
            .merge(target_df, on="Current_NAV_Date_dt")
            .sort_values("Target_Date", kind="mergesort")
        )

        sip_data = pd.merge_asof(
            sip_grid,
            nav_asof[["Scheme_Code", "NAV_Date_dt", "NAV"]],
            left_on="Target_Date",
            right_on="NAV_Date_dt",
            by="Scheme_Code",
            direction="backward",
        )
        sip_data["Units"] = sip_amount / sip_data["NAV"]
        sip_data["Is_Valid"] = sip_data["Units"].notna().astype(np.int32)

        for prefix, months in sip_intervals:
            subset = sip_data[sip_data["Month_Offset"] <= months]

            agg = subset.groupby("Scheme_Code", sort=False).agg(
                Units=("Units", "sum"),
                Valid_Months=("Is_Valid", "sum"),
            ).reset_index()

            mask = agg["Valid_Months"] == months
            agg.loc[~mask, "Units"] = np.nan
            agg["Invested"] = np.where(mask, months * sip_amount, np.nan)

            metadata_df = metadata_df.merge(
                agg[["Scheme_Code", "Units", "Invested"]],
                on="Scheme_Code",
                how="left",
            )

            metadata_df[f"{prefix}_SIP_Return_Pct"] = (
                ((metadata_df["Units"] * metadata_df["Current_NAV"]) - metadata_df["Invested"])
                / metadata_df["Invested"]
            ) * 100

            # Calculate Vectorized XIRR for periods >= 1 Year
            if "Year" in prefix:
                valid_mask = (metadata_df["Invested"].notna() & metadata_df["Current_NAV"].notna()).values
                current_values = (metadata_df["Units"] * metadata_df["Current_NAV"]).values[valid_mask]

                if len(current_values) > 0:
                    R = np.full(len(current_values), 0.1)
                    T = np.arange(1, months + 1) / 12.0

                    # Newton-Raphson solver
                    for _ in range(15):
                        one_plus_r = np.maximum(1 + R, 1e-5)

                        term1 = one_plus_r[:, None] ** T[None, :]
                        f_val = np.sum(sip_amount * term1, axis=1) - current_values

                        term2 = one_plus_r[:, None] ** (T[None, :] - 1)
                        f_prime = np.sum(sip_amount * T[None, :] * term2, axis=1)

                        f_prime = np.where(np.abs(f_prime) < 1e-12, 1e-12, f_prime)
                        R = np.clip(R - f_val / f_prime, -0.99, 10.0)

                    R = np.where(np.isfinite(R), R, np.nan)

                    xirr_result = np.full(len(metadata_df), np.nan)
                    xirr_result[valid_mask] = R * 100
                    metadata_df[f"{prefix}_SIP_XIRR_Pct"] = xirr_result

            metadata_df = metadata_df.drop(columns=["Units", "Invested"])

        del sip_grid, sip_data, nav_asof
        return metadata_df
