"""
Creator: @Saket
Email: anshusaketsingh@gmail.com
"""

import pandas as pd
from .base import BaseExporter, get_temp_path, commit_with_backup


class CSVExporter(BaseExporter):
    def export(self, metadata_df: pd.DataFrame, nav_df: pd.DataFrame, filename: str, holidays_df: pd.DataFrame = None) -> bool:
        target_path = self.output_dir / filename
        temp_path = get_temp_path(target_path)
        print(f"\nCreating CSV file: {target_path}")
        try:
            merged_df = pd.merge(
                nav_df,
                metadata_df[["Scheme_Code", "Mutual_Fund_Name", "Fund_House", "Asset_Class"]],
                on="Scheme_Code",
                how="left"
            )
            merged_df.to_csv(str(temp_path), index=False)
            commit_with_backup(temp_path, target_path)
            print(f"CSV file created: {target_path}")
            return True
        except Exception as e:
            print(f"Error creating CSV file: {e}")
            if temp_path.exists():
                try:
                    temp_path.unlink()
                except Exception:
                    pass
            return False
