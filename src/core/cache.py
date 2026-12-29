"""
Creator: @Saket
Email: anshusaketsingh@gmail.com
"""

import json
import threading
from pathlib import Path
from datetime import datetime
import ast

import pandas as pd
import numpy as np

class CacheManager:
    """Manages Parquet-based caching for NAV records and scheme metadata."""
    def __init__(self, data_dir: str = "data"):
        self.cache_dir = Path(data_dir)
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        
        self.nav_cache_parquet = self.cache_dir / "nav_data_cache.parquet"
        self.metadata_cache_parquet = self.cache_dir / "scheme_metadata_cache.parquet"
        
        self.nav_cache_meta_file = self.cache_dir / "nav_cache_metadata.json"
        self.scheme_cache_meta_file = self.cache_dir / "scheme_cache_metadata.json"
        
        # Migrate old single-tracker file to the separated nav tracker
        old_meta_file = self.cache_dir / "cache_metadata.json"
        if old_meta_file.exists() and not self.nav_cache_meta_file.exists():
            old_meta_file.rename(self.nav_cache_meta_file)
        
        self.cache_lock = threading.Lock()
        self.nav_dirty = False
        self.metadata_dirty = False
        
        # Load state
        self.nav_cache_df = self._load_nav_cache()
        self.metadata_cache = self._load_metadata_cache()
        self._reset_cache_stats()

    # ------------------------------------------------------------------
    # Cache Wiping
    # ------------------------------------------------------------------
    def clear_all(self):
        with self.cache_lock:
            # Clear memory
            self.nav_cache_df = pd.DataFrame(columns=["Scheme_Code", "NAV_Date", "NAV"])
            self.metadata_cache = {}
            self._reset_cache_stats()
            self.last_cache_update = None
            self.oldest_synced_date = '9999-12-31'
            self.nav_dirty = False
            self.metadata_dirty = False
            
            # Delete files in data directory
            if self.cache_dir.exists():
                import shutil
                for item in self.cache_dir.iterdir():
                    if item.is_file():
                        try:
                            item.unlink()
                        except Exception as e:
                            print(f"Warning: Could not delete cache file {item}: {e}")

    # ------------------------------------------------------------------
    # Statistics Tracking
    # ------------------------------------------------------------------
    def _reset_cache_stats(self):
        self.cache_stats = {
            "hits": 0, "misses": 0, "metadata_hits": 0, "metadata_misses": 0, "new_data": 0
        }

    def increment_cache_stat(self, key: str, increment: int = 1):
        self.cache_stats.setdefault(key, 0)
        self.cache_stats[key] += increment

    def get_cache_stat(self, key: str, default: int = 0) -> int:
        return self.cache_stats.get(key, default)

    # ------------------------------------------------------------------
    # NAV Cache
    # ------------------------------------------------------------------
    def _load_nav_cache(self) -> pd.DataFrame:
        self.last_cache_update = None
        if self.nav_cache_parquet.exists():
            df = pd.read_parquet(self.nav_cache_parquet, engine="pyarrow")
            if not df.empty and "Scheme_Code" in df.columns and df["Scheme_Code"].dtype != object and str(df["Scheme_Code"].dtype) != "string" and str(df["Scheme_Code"].dtype) != "str":
                df["Scheme_Code"] = df["Scheme_Code"].astype(str)
            if self.nav_cache_meta_file.exists():
                try:
                    with open(self.nav_cache_meta_file) as f:
                        meta = json.load(f)
                    self.last_cache_update = meta.get('last_updated')
                    self.oldest_synced_date = meta.get('oldest_synced_date', '9999-12-31')
                except Exception:
                    self.oldest_synced_date = '9999-12-31'
            return df
        self.oldest_synced_date = '9999-12-31'
        return pd.DataFrame(columns=["Scheme_Code", "NAV_Date", "NAV"])

    def save_nav_cache(self, force: bool = False):
        if not self.nav_dirty and not force:
            return
        try:
            with self.cache_lock:
                if self.nav_cache_df is None or self.nav_cache_df.empty:
                    if self.nav_cache_parquet.exists():
                        self.nav_cache_parquet.unlink()
                    if self.nav_cache_meta_file.exists():
                        self.nav_cache_meta_file.unlink()
                    self.nav_dirty = False
                    return
                
                self.nav_cache_df.to_parquet(
                    self.nav_cache_parquet,
                    engine="pyarrow",
                    compression="snappy",
                    index=False,
                )
                
                unique_schemes = self.nav_cache_df["Scheme_Code"].nunique()
                total_records = len(self.nav_cache_df)
                
                meta = {
                    "last_updated": datetime.now().isoformat(),
                    "schemes_cached": unique_schemes,
                    "total_records": total_records,
                    "cache_policy": "parquet_accumulative",
                    "oldest_synced_date": getattr(self, 'oldest_synced_date', '9999-12-31')
                }
                with open(self.nav_cache_meta_file, "w") as f:
                    json.dump(meta, f, indent=2)
                self.last_cache_update = meta["last_updated"]
                self.nav_dirty = False

        except Exception as e:
            print(f"Warning: Error saving NAV cache: {e}")

    # ------------------------------------------------------------------
    # Metadata Cache
    # ------------------------------------------------------------------
    def _load_metadata_cache(self) -> dict:
        if self.metadata_cache_parquet.exists():
            try:
                df = pd.read_parquet(self.metadata_cache_parquet, engine="pyarrow")
                df = df.set_index('Scheme_Code')
                df = df.replace({np.nan: None})
                res = df.to_dict(orient='index')
                for code, data in res.items():
                    for key in ["raw_details", "raw_quote", "processed_metadata"]:
                        if key in data and isinstance(data[key], str) and data[key] not in ("None", ""):
                            try:
                                data[key] = json.loads(data[key])
                            except json.JSONDecodeError:
                                # Fallback for old cache format
                                try:
                                    data[key] = ast.literal_eval(data[key])
                                except Exception:
                                    pass
                return res
            except Exception as e:
                print(f"Warning: Failed to load parquet metadata cache: {e}")
                return {}
        return {}

    def save_metadata_cache(self, force: bool = False):
        if not self.metadata_dirty and not force:
            return
        try:
            with self.cache_lock:
                if not self.metadata_cache:
                    if self.metadata_cache_parquet.exists():
                        self.metadata_cache_parquet.unlink()
                    if self.scheme_cache_meta_file.exists():
                        self.scheme_cache_meta_file.unlink()
                    self.metadata_dirty = False
                    return
                df = pd.DataFrame.from_dict(self.metadata_cache, orient='index')
                df.index.name = 'Scheme_Code'
                df = df.reset_index()
                for col in df.columns:
                    if col in ["raw_details", "raw_quote", "processed_metadata"]:
                        df[col] = df[col].apply(lambda x: json.dumps(x) if isinstance(x, dict) else str(x))
                    else:
                        df[col] = df[col].astype(str)
                df.to_parquet(
                    self.metadata_cache_parquet,
                    engine="pyarrow",
                    compression="snappy",
                    index=False,
                )
        except Exception as e:
            print(f"Warning: Error saving metadata cache: {e}")
            return
            
        try:
            with self.cache_lock:
                unique_schemes = len(self.metadata_cache)
                meta = {
                    "last_updated": datetime.now().isoformat(),
                    "schemes_cached": unique_schemes,
                    "cache_policy": "parquet_snapshot"
                }
                with open(self.scheme_cache_meta_file, "w") as f:
                    json.dump(meta, f, indent=2)
                self.metadata_dirty = False
        except Exception as e:
            print(f"Warning: Error saving scheme cache tracker: {e}")

    def get_cached_metadata(self, scheme_code: str) -> dict:
        if scheme_code in self.metadata_cache:
            self.increment_cache_stat("metadata_hits")
            return self.metadata_cache[scheme_code]
        self.increment_cache_stat("metadata_misses")
        return None

    def update_metadata_cache(self, scheme_code: str, scheme_details: dict, nav_quote: dict, processed_metadata: dict):
        with self.cache_lock:
            self.metadata_cache[str(scheme_code)] = {
                "raw_details": scheme_details,
                "raw_quote": nav_quote,
                "processed_metadata": processed_metadata
            }
            self.metadata_dirty = True

    # ------------------------------------------------------------------
    # Freshness
    # ------------------------------------------------------------------
    def is_cache_fresh(self, hours: int = 12) -> bool:
        if not getattr(self, "last_cache_update", None):
            return False
        try:
            last_dt = datetime.fromisoformat(self.last_cache_update)
            if (datetime.now() - last_dt).total_seconds() < hours * 3600:
                return True
        except Exception:
            pass
        return False
