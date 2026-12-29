"""
Creator: @Saket
Email: anshusaketsingh@gmail.com
"""

import os
import tempfile
import time
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from .base import BaseExporter, get_temp_path, commit_with_backup


class HyperExporter(BaseExporter):
    def export(self, metadata_df: pd.DataFrame, nav_df: pd.DataFrame, filename: str, holidays_df: pd.DataFrame = None) -> bool:
        from tableauhyperapi import (
            HyperProcess, Connection, Telemetry, CreateMode,
            TableDefinition, SqlType
        )
        target_path = self.output_dir / filename
        temp_path = get_temp_path(target_path)
        print(f"\nCreating Tableau Hyper file: {target_path}")
        t0 = time.time()

        try:
            with tempfile.TemporaryDirectory() as tmp_dir:
                meta_pq_path = os.path.join(tmp_dir, "metadata.parquet")
                nav_pq_path = os.path.join(tmp_dir, "nav.parquet")

                # 1. Stage MutualFund_Metadata as Parquet (all columns TEXT)
                if not metadata_df.empty:
                    meta_arrays = {}
                    for col in metadata_df.columns:
                        s = metadata_df[col]
                        # Convert non-null values to str, keep nulls as None
                        str_vals = [
                            str(v) if (v is not None and not (isinstance(v, float) and np.isnan(v))) else None
                            for v in s.tolist()
                        ]
                        meta_arrays[col] = pa.array(str_vals, type=pa.string())
                    pq.write_table(pa.table(meta_arrays), meta_pq_path, compression="NONE")

                # 2. Stage MutualFund_NAV as Parquet using fast unique-date mapping
                if not nav_df.empty:
                    unique_dates = nav_df["NAV_Date"].dropna().unique()
                    parsed_unique = pd.to_datetime(unique_dates, format="%Y-%m-%d", errors="coerce")

                    date_map = dict(zip(unique_dates, parsed_unique.date))
                    year_map = dict(zip(unique_dates, parsed_unique.year.astype("Int32")))
                    month_map = dict(zip(unique_dates, parsed_unique.month.astype("Int32")))
                    day_map = dict(zip(unique_dates, parsed_unique.day.astype("Int32")))
                    weekday_map = dict(zip(unique_dates, parsed_unique.day_name()))

                    nav_numeric = pd.to_numeric(nav_df["NAV"], errors="coerce").to_numpy(dtype=np.float64, copy=False)
                    valid_nav = np.where((nav_numeric > 0) & (nav_numeric < 100_000), nav_numeric, np.nan)

                    nav_table_pa = pa.table({
                        "Scheme_Code": pa.array(nav_df["Scheme_Code"].astype(str), type=pa.string()),
                        "NAV_Date":    pa.array(nav_df["NAV_Date"].map(date_map), type=pa.date32()),
                        "NAV":         pa.array(valid_nav, type=pa.float64(), from_pandas=True),
                        "NAV_Year":    pa.array(nav_df["NAV_Date"].map(year_map), type=pa.int32()),
                        "NAV_Month":   pa.array(nav_df["NAV_Date"].map(month_map), type=pa.int32()),
                        "NAV_Day":     pa.array(nav_df["NAV_Date"].map(day_map), type=pa.int32()),
                        "NAV_Weekday": pa.array(nav_df["NAV_Date"].map(weekday_map), type=pa.string()),
                    })
                    pq.write_table(nav_table_pa, nav_pq_path, compression="NONE")

                # 3. Bulk-load into Hyper via native C++ COPY FROM Parquet
                with HyperProcess(
                    telemetry=Telemetry.DO_NOT_SEND_USAGE_DATA_TO_TABLEAU,
                    parameters={"log_config": ""}
                ) as hyper:
                    with Connection(
                        endpoint=hyper.endpoint,
                        database=str(temp_path),
                        create_mode=CreateMode.CREATE_AND_REPLACE,
                    ) as conn:
                        metadata_columns = [
                            TableDefinition.Column(col, SqlType.text())
                            for col in metadata_df.columns
                        ]
                        metadata_table = TableDefinition(
                            table_name="MutualFund_Metadata",
                            columns=metadata_columns,
                        )
                        nav_table = TableDefinition(
                            table_name="MutualFund_NAV",
                            columns=[
                                TableDefinition.Column("Scheme_Code", SqlType.text()),
                                TableDefinition.Column("NAV_Date",    SqlType.date()),
                                TableDefinition.Column("NAV",         SqlType.double()),
                                TableDefinition.Column("NAV_Year",    SqlType.int()),
                                TableDefinition.Column("NAV_Month",   SqlType.int()),
                                TableDefinition.Column("NAV_Day",     SqlType.int()),
                                TableDefinition.Column("NAV_Weekday", SqlType.text()),
                            ],
                        )

                        conn.catalog.create_table(metadata_table)
                        conn.catalog.create_table(nav_table)

                        if not metadata_df.empty:
                            escaped_meta = meta_pq_path.replace("'", "''")
                            m_cnt = conn.execute_command(
                                f"COPY \"MutualFund_Metadata\" FROM '{escaped_meta}' WITH (FORMAT => 'parquet')"
                            )
                            print(f"  Inserted {m_cnt:,} metadata records.")

                        if not nav_df.empty:
                            escaped_nav = nav_pq_path.replace("'", "''")
                            n_cnt = conn.execute_command(
                                f"COPY \"MutualFund_NAV\" FROM '{escaped_nav}' WITH (FORMAT => 'parquet')"
                            )
                            print(f"  Inserted {n_cnt:,} NAV records.")

            # 4. Append Sensex Holidays table if provided
            if holidays_df is not None and not holidays_df.empty:
                import pantab
                print("  Appending Sensex Holidays to Hyper file...")
                pantab.frames_to_hyper({"Indian_Sensex_Holiday": holidays_df}, str(temp_path), table_mode="a")

            # 5. Atomically rotate previous file to _backup and promote new file
            commit_with_backup(temp_path, target_path)
            print(f"Hyper file ready in {time.time() - t0:.2f}s: {target_path}")
            return True

        except Exception as e:
            print(f"Error creating Hyper file: {e}")
            if temp_path.exists():
                try:
                    temp_path.unlink()
                except Exception:
                    pass
            return False
