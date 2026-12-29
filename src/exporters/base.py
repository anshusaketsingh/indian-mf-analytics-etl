"""
Creator: @Saket
Email: anshusaketsingh@gmail.com
"""

from abc import ABC, abstractmethod
import os
from pathlib import Path
import pandas as pd


def get_backup_path(target_path: Path) -> Path:
    """Return the standard backup filepath alongside target_path (e.g. name_backup.ext)."""
    return target_path.with_name(f"{target_path.stem}_backup{target_path.suffix}")


def get_temp_path(target_path: Path) -> Path:
    """Return a temporary staging path preserving the file extension."""
    return target_path.with_name(f".{target_path.stem}.tmp{target_path.suffix}")


def commit_with_backup(temp_path: Path, target_path: Path) -> Path:
    """
    Atomically rotate an existing output file to `<stem>_backup<suffix>` and
    promote `temp_path` to `target_path`.

    Ensures the output folder only retains the current file (standard name)
    and the immediately prior run file (backup), while keeping both safe if
    a run fails mid-write.
    """
    backup_path = get_backup_path(target_path)
    if target_path.exists():
        os.replace(target_path, backup_path)
        print(f"Rotated previous output to backup: {backup_path}")
    os.replace(temp_path, target_path)
    print(f"Promoted new output to: {target_path}")
    return target_path


class BaseExporter(ABC):
    def __init__(self, output_dir: str = "output"):
        self.output_dir = Path(output_dir)
        self.output_dir.mkdir(parents=True, exist_ok=True)

    @abstractmethod
    def export(self, metadata_df: pd.DataFrame, nav_df: pd.DataFrame, filename: str, holidays_df: pd.DataFrame = None) -> bool:
        """Export the DataFrames to the specified file format."""
        pass
