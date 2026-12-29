"""
Creator: @Saket
Email: anshusaketsingh@gmail.com
"""

import sqlite3
import pandas as pd
from .base import BaseExporter, get_temp_path, commit_with_backup


class SQLiteExporter(BaseExporter):
    def export(self, metadata_df: pd.DataFrame, nav_df: pd.DataFrame, filename: str, holidays_df: pd.DataFrame = None) -> bool:
        target_path = self.output_dir / filename
        temp_path = get_temp_path(target_path)
        print(f"\nCreating SQLite database: {target_path}")
        try:
            with sqlite3.connect(str(temp_path)) as conn:
                metadata_df.to_sql("MutualFund_Metadata", conn, if_exists="replace", index=False)
                nav_df.to_sql("MutualFund_NAV", conn, if_exists="replace", index=False)
                
                if holidays_df is not None and not holidays_df.empty:
                    holidays_df.to_sql("Indian_Sensex_Holiday", conn, if_exists="replace", index=False)
                
                # Create indices for better query performance
                conn.execute("CREATE INDEX IF NOT EXISTS idx_nav_scheme ON MutualFund_NAV (Scheme_Code)")
                conn.execute("CREATE INDEX IF NOT EXISTS idx_nav_date ON MutualFund_NAV (NAV_Date)")
                conn.execute("CREATE INDEX IF NOT EXISTS idx_meta_scheme ON MutualFund_Metadata (Scheme_Code)")
                
            commit_with_backup(temp_path, target_path)
            print(f"SQLite database created: {target_path}")
            return True
        except Exception as e:
            print(f"Error creating SQLite database: {e}")
            if temp_path.exists():
                try:
                    temp_path.unlink()
                except Exception:
                    pass
            return False
