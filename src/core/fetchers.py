"""
Creator: @Saket
Email: anshusaketsingh@gmail.com
"""

from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Dict, List, Optional, Tuple
import pandas as pd
from tqdm import tqdm

from .utils import (
    get_default_date_range,
    india_now,
    market_nav_date,
    parse_date_input,
    validate_date_range,
    normalize_filter,
    classify_category,
    extract_sub_category,
    extract_plan_type,
    extract_investment_plan,
    extract_clean_fund_name
)


_PLAN_HINTS = ("direct", "regular", "growth", "idcw", "dividend", "bonus", "etf")


def _scheme_name_score(name: str) -> int:
    text = (name or "").lower()
    return sum(1 for hint in _PLAN_HINTS if hint in text)


def _prefer_scheme_name(*names: str) -> str:
    """Keep the scheme name that still includes Direct/Regular/Growth/IDCW detail."""
    best = ""
    best_score = -1
    for name in names:
        text = (name or "").strip()
        if not text:
            continue
        score = _scheme_name_score(text)
        if score > best_score or (score == best_score and len(text) > len(best)):
            best = text
            best_score = score
    return best


def _format_fund_house(fund_house: str, fallback_name: str = "") -> str:
    """Properly format the fund house name while preserving acronyms (e.g. HDFC, SBI)."""
    if not fund_house or fund_house.strip() == "":
        fund_house = fallback_name.split()[0] if fallback_name else "Unknown"
    words = []
    for w in fund_house.split():
        if w.upper() in ("MUTUAL", "FUND"):
            words.append(w.title())
        elif w.isupper():
            words.append(w)
        else:
            words.append(w.title())
    return " ".join(words)


def _fast_parse_mfapi_nav(code: str, nav_list: List[dict]) -> Tuple[List[str], List[str], List[float]]:
    """
    Fast parser for mfapi.in data list: [{'date': '28-12-2026', 'nav': '31.4826'}, ...].
    Uses direct string slicing for standard DD-MM-YYYY dates (~50x faster than pd.to_datetime).
    """
    codes: List[str] = []
    dates: List[str] = []
    navs: List[float] = []
    code_str = str(code)

    for item in nav_list:
        d = item.get("date")
        v = item.get("nav")
        if not d or v is None:
            continue
        try:
            nav_val = float(v)
        except (ValueError, TypeError):
            continue

        if len(d) == 10 and d[2] == "-" and d[5] == "-":
            # DD-MM-YYYY -> YYYY-MM-DD
            iso_date = f"{d[6:10]}-{d[3:5]}-{d[0:2]}"
        else:
            try:
                iso_date = pd.to_datetime(d, dayfirst=True).strftime("%Y-%m-%d")
            except Exception:
                continue

        codes.append(code_str)
        dates.append(iso_date)
        navs.append(nav_val)

    return codes, dates, navs


class MetadataFetcher:
    def __init__(self, api, cache, max_workers: int = 30):
        self.api = api
        self.cache = cache
        self.max_workers = max_workers
        self.newly_discovered_codes = set()

    def _process_single_metadata(self, args):
        code, name, amfi_info = args
        try:
            scheme_data = self.api.get_scheme_details(code)
            if not scheme_data or not isinstance(scheme_data, dict):
                # Fallback to AMFI NAVAll.txt metadata so we never drop a valid scheme
                if amfi_info:
                    scheme_data = {
                        "fund_house": amfi_info.get("fund_house", "Unknown"),
                        "scheme_type": amfi_info.get("scheme_type", "Unknown"),
                        "scheme_category": amfi_info.get("scheme_category", "Unknown"),
                        "scheme_code": code,
                        "scheme_name": name,
                        "scheme_start_date": "",
                    }
                else:
                    return None

            fund_house = _format_fund_house(
                scheme_data.get("fund_house") or (amfi_info.get("fund_house") if amfi_info else ""),
                name,
            )

            scheme_start_dt_info = scheme_data.get("scheme_start_date", "")
            scheme_start_date = None

            if isinstance(scheme_start_dt_info, dict):
                date_str = scheme_start_dt_info.get("date")
            elif isinstance(scheme_start_dt_info, str) and scheme_start_dt_info:
                try:
                    import ast
                    parsed = ast.literal_eval(scheme_start_dt_info)
                    date_str = parsed.get("date") if isinstance(parsed, dict) else scheme_start_dt_info
                except Exception:
                    date_str = scheme_start_dt_info
            else:
                date_str = None

            if date_str:
                try:
                    if len(date_str) == 10 and date_str[2] == "-" and date_str[5] == "-":
                        scheme_start_date = f"{date_str[6:10]}-{date_str[3:5]}-{date_str[0:2]}"
                    else:
                        scheme_start_date = pd.to_datetime(date_str, dayfirst=True).strftime("%Y-%m-%d")
                except Exception:
                    pass

            scheme_category = scheme_data.get("scheme_category") or (
                amfi_info.get("scheme_category", "Unknown") if amfi_info else "Unknown"
            )
            scheme_type = scheme_data.get("scheme_type") or (
                amfi_info.get("scheme_type", "Unknown") if amfi_info else "Unknown"
            )
            name = _prefer_scheme_name(scheme_data.get("scheme_name"), name)

            fund_info = {
                "Scheme_Code":            code,
                "Mutual_Fund_Name":       extract_clean_fund_name(name),
                "Raw_Scheme_Name":        name,
                "Fund_House":             fund_house,
                "Scheme_Type":            scheme_type,
                "Scheme_Category":        scheme_category,
                "Fund_Category":          extract_sub_category(scheme_category),
                "Plan_Type":              extract_plan_type(name),
                "Investment_Plan":        extract_investment_plan(name),
                "Scheme_Start_Date":      scheme_start_date,
                "Scheme_Start_Date_Info": str(scheme_start_dt_info),
                "Current_NAV":            None,
                "Last_Updated":           datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "Asset_Class":            classify_category(scheme_category),
            }
            self.cache.update_metadata_cache(code, scheme_data, {}, fund_info)
            return fund_info
        except Exception:
            return None

    def get_metadata(self, fund_house_filter=None, category_filter=None, progress_callback=None, refresh_mode="Partial Refresh") -> pd.DataFrame:
        fund_houses = normalize_filter(fund_house_filter)
        categories = normalize_filter(category_filter)
        self.newly_discovered_codes = set()

        print("Fetching scheme codes from AMFI NAVAll.txt...")
        amfi_schemes, _ = self.api.get_amfi_nav_all()
        if not amfi_schemes:
            print("Failed to fetch scheme codes.")
            return pd.DataFrame()

        if fund_houses:
            filtered = {
                code: info for code, info in amfi_schemes.items()
                if any(fh.lower() in info["raw_name"].lower() for fh in fund_houses)
            }
        else:
            filtered = amfi_schemes

        fund_data = []
        to_fetch = {}
        cats_lower = [c.lower() for c in categories] if categories else []

        for code, info in filtered.items():
            hit = self.cache.get_cached_metadata(code)
            if hit and hit.get("processed_metadata"):
                result = dict(hit["processed_metadata"])
                raw_name = (info.get("raw_name") or "").strip()
                cached_raw = str(result.get("Raw_Scheme_Name") or "").strip()
                chosen_name = _prefer_scheme_name(cached_raw, raw_name)
                # AMFI's 8-column file often leaves Plan/Option blank. Keep the richer
                # cached/mfapi name so Direct/Growth filters do not collapse to Others.
                if chosen_name and chosen_name != cached_raw:
                    result["Raw_Scheme_Name"] = chosen_name
                    result["Mutual_Fund_Name"] = extract_clean_fund_name(chosen_name)
                    result["Plan_Type"] = extract_plan_type(chosen_name)
                    result["Investment_Plan"] = extract_investment_plan(chosen_name)
                    self.cache.update_metadata_cache(
                        code,
                        hit.get("raw_details") or {},
                        hit.get("raw_quote") or {},
                        result,
                    )
                if not (cats_lower and not any(c in result.get("Asset_Class", "").lower() for c in cats_lower)):
                    fund_data.append(result)
            else:
                to_fetch[code] = info

        print(f"Cache: {len(fund_data)} hits, {len(to_fetch)} to fetch via API")

        if to_fetch:
            self.newly_discovered_codes = set(to_fetch.keys())
            print(f"Fetching {len(to_fetch)} missing metadata records...")
            with tqdm(total=len(to_fetch), desc="Metadata Progress", unit="scheme") as pbar:
                with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
                    futures = {
                        executor.submit(
                            self._process_single_metadata,
                            (code, info["raw_name"], info)
                        ): code
                        for code, info in to_fetch.items()
                    }
                    completed = 0
                    for future in as_completed(futures):
                        res = future.result()
                        if res:
                            if not (cats_lower and not any(c in res.get("Asset_Class", "").lower() for c in cats_lower)):
                                fund_data.append(res)
                        pbar.update(1)
                        completed += 1
                        if progress_callback:
                            progress_callback(completed, len(to_fetch), "Fetching Metadata")

        return pd.DataFrame(fund_data)


class NavFetcher:
    def __init__(self, api, cache, max_workers: int = 30):
        self.api = api
        self.cache = cache
        self.max_workers = max_workers

    def _build_date_chunks(self, start_dt: datetime, end_dt: datetime, chunk_days: int = 21) -> List[Tuple[str, str]]:
        """Split a date range into chunk_days-sized inclusive windows."""
        chunks = []
        cursor = start_dt
        while cursor <= end_dt:
            chunk_end = min(cursor + timedelta(days=chunk_days - 1), end_dt)
            chunks.append((cursor.strftime("%Y-%m-%d"), chunk_end.strftime("%Y-%m-%d")))
            cursor = chunk_end + timedelta(days=1)
        return chunks

    def _has_intermediate_weekdays(self, start_dt: datetime, end_dt: datetime) -> bool:
        """Return True if there is any Mon-Fri date strictly before end_dt in [start_dt, end_dt)."""
        cursor = start_dt
        while cursor < end_dt:
            if cursor.weekday() < 5:
                return True
            cursor += timedelta(days=1)
        return False

    @staticmethod
    def _as_iso_date(value) -> Optional[str]:
        if value is None or (isinstance(value, float) and pd.isna(value)):
            return None
        if hasattr(value, "strftime"):
            try:
                return value.strftime("%Y-%m-%d")
            except Exception:
                pass
        text = str(value).strip()
        if len(text) >= 10 and text[4] == "-" and text[7] == "-":
            return text[:10]
        parsed = pd.to_datetime(text, errors="coerce", dayfirst=True)
        if pd.isna(parsed):
            return None
        return parsed.strftime("%Y-%m-%d")

    def _normalize_nav_cache_dates(self) -> None:
        df = self.cache.nav_cache_df
        if df is None or df.empty or "NAV_Date" not in df.columns:
            return
        if str(df["NAV_Date"].dtype) == "string" or df["NAV_Date"].dtype == object:
            sample = df["NAV_Date"].dropna().head(1)
            if sample.empty or (isinstance(sample.iloc[0], str) and len(sample.iloc[0]) >= 10 and sample.iloc[0][4] == "-"):
                return
        df = df.copy()
        df["NAV_Date"] = df["NAV_Date"].map(self._as_iso_date)
        df["Scheme_Code"] = df["Scheme_Code"].astype(str)
        self.cache.nav_cache_df = df

    def _amfi_snapshot_df(
        self,
        amfi_schemes: Dict[str, dict],
        scheme_code_set: set,
        start_str: str,
        end_str: str,
    ) -> pd.DataFrame:
        rows = []
        for code, info in (amfi_schemes or {}).items():
            if code not in scheme_code_set:
                continue
            nav_date = self._as_iso_date(info.get("date"))
            nav_val = info.get("nav")
            if not nav_date or nav_val is None:
                continue
            if start_str <= nav_date <= end_str:
                rows.append((code, nav_date, nav_val))
        if not rows:
            return pd.DataFrame(columns=["Scheme_Code", "NAV_Date", "NAV"])
        return pd.DataFrame(rows, columns=["Scheme_Code", "NAV_Date", "NAV"])

    def _download_amfi_bulk_range(
        self,
        start_dt: datetime,
        end_dt: datetime,
        scheme_code_set: set,
        progress_callback=None,
    ) -> tuple[List[pd.DataFrame], bool]:
        if start_dt > end_dt:
            return [], True
        chunks = self._build_date_chunks(start_dt, end_dt, chunk_days=21)
        print(
            f"AMFI bulk history: downloading {start_dt.strftime('%Y-%m-%d')} to "
            f"{end_dt.strftime('%Y-%m-%d')} in {len(chunks)} chunk(s)..."
        )
        frames: List[pd.DataFrame] = []
        failed = 0
        bulk_workers = min(6, max(1, len(chunks)))
        with tqdm(total=len(chunks), desc="NAV Bulk Chunks", unit="chunk") as pbar:
            with ThreadPoolExecutor(max_workers=bulk_workers) as executor:
                futures = {
                    executor.submit(self.api.get_amfi_bulk_nav_history, c_start, c_end): (c_start, c_end)
                    for c_start, c_end in chunks
                }
                completed = 0
                for future in as_completed(futures):
                    chunk_range = futures[future]
                    try:
                        chunk_df = future.result()
                        if chunk_df is not None and not chunk_df.empty:
                            chunk_df = chunk_df[chunk_df["Scheme_Code"].isin(scheme_code_set)]
                            if not chunk_df.empty:
                                frames.append(chunk_df)
                        else:
                            failed += 1
                            print(f"Warning: AMFI bulk chunk {chunk_range} returned no rows")
                    except Exception as e:
                        failed += 1
                        print(f"Warning: AMFI bulk chunk {chunk_range} failed: {e}")
                    pbar.update(1)
                    completed += 1
                    if progress_callback:
                        progress_callback(completed, len(chunks), "Fetching NAV")
        succeeded = bool(frames) and failed == 0
        if frames and failed:
            print(f"Warning: AMFI bulk history partially succeeded ({failed} chunk(s) failed).")
            succeeded = True
        return frames, succeeded

    def _sparse_history_codes(self, scheme_codes, amfi_schemes, latest_amfi_date) -> List[str]:
        """Return currently priced schemes whose cached NAV history is too thin."""
        if self.cache.nav_cache_df is None or self.cache.nav_cache_df.empty:
            return [str(code) for code in scheme_codes]
        latest = market_nav_date(
            self._as_iso_date((amfi_schemes or {}).get(str(code), {}).get("date"))
            for code in scheme_codes
        ) or self._as_iso_date(latest_amfi_date)
        if not latest:
            return []
        recent_codes = []
        for code in scheme_codes:
            amfi_dt = self._as_iso_date((amfi_schemes or {}).get(code, {}).get("date"))
            if amfi_dt and amfi_dt >= latest:
                recent_codes.append(str(code))
        if len(recent_codes) < 100:
            return []
        subset = self.cache.nav_cache_df.loc[
            self.cache.nav_cache_df["Scheme_Code"].astype(str).isin(set(recent_codes)),
            ["Scheme_Code"],
        ].copy()
        subset["Scheme_Code"] = subset["Scheme_Code"].astype(str)
        counts = subset.groupby("Scheme_Code").size()
        sparse = [code for code in recent_codes if int(counts.get(code, 0)) < 250]
        median_rows = float(counts.reindex(recent_codes).fillna(0).median()) if recent_codes else 0.0
        print(
            f"NAV history coverage: median {median_rows:.0f} rows; "
            f"{len(sparse):,} of {len(recent_codes):,} current schemes have fewer than 250 cached NAVs."
        )
        if median_rows < 250 or (len(sparse) / len(recent_codes)) > 0.35:
            return sparse
        return []

    def _stale_scheme_codes(
        self,
        scheme_codes: List[str],
        amfi_schemes: Dict[str, dict],
        scheme_code_set: set,
    ) -> List[str]:
        if self.cache.nav_cache_df.empty:
            return list(scheme_codes)
        cached_max = (
            self.cache.nav_cache_df.loc[self.cache.nav_cache_df["Scheme_Code"].isin(scheme_code_set)]
            .groupby("Scheme_Code")["NAV_Date"]
            .max()
            .to_dict()
        )
        stale = []
        for code in scheme_codes:
            amfi_dt = self._as_iso_date((amfi_schemes or {}).get(code, {}).get("date"))
            cached_dt = self._as_iso_date(cached_max.get(code))
            if amfi_dt and (cached_dt is None or amfi_dt > cached_dt):
                stale.append(code)
        return stale

    def _fetch_schemes_via_mfapi(self, codes_to_fetch: List[str], progress_callback=None) -> pd.DataFrame:
        """Fetch full NAV history for a list of scheme codes in parallel via mfapi.in (reusing prefetched data)."""
        all_codes: List[str] = []
        all_dates: List[str] = []
        all_navs: List[float] = []

        def fetch_one(code: str):
            data_list = self.api.get_scheme_historical_nav(code, as_Dataframe=False)
            if isinstance(data_list, list) and data_list:
                return _fast_parse_mfapi_nav(code, data_list)
            return None

        print(f"Fetching NAV history via mfapi.in for {len(codes_to_fetch)} schemes...")
        with tqdm(total=len(codes_to_fetch), desc="NAV Progress", unit="scheme") as pbar:
            with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
                futures = {executor.submit(fetch_one, code): code for code in codes_to_fetch}
                completed = 0
                for future in as_completed(futures):
                    res = future.result()
                    if res:
                        c_list, d_list, n_list = res
                        all_codes.extend(c_list)
                        all_dates.extend(d_list)
                        all_navs.extend(n_list)
                    pbar.update(1)
                    completed += 1
                    if progress_callback:
                        progress_callback(completed, len(codes_to_fetch), "Fetching NAV")

        if not all_codes:
            return pd.DataFrame(columns=["Scheme_Code", "NAV_Date", "NAV"])

        return pd.DataFrame({
            "Scheme_Code": all_codes,
            "NAV_Date": all_dates,
            "NAV": all_navs,
        })

    def get_daily_nav(
        self,
        scheme_codes,
        start_date=None,
        end_date=None,
        progress_callback=None,
        refresh_mode="Partial Refresh",
        cache_freshness_hours=3,
        newly_discovered_codes=None,
    ) -> pd.DataFrame:
        if start_date is None and end_date is None:
            start_date, end_date = get_default_date_range()
        else:
            start_date = parse_date_input(start_date) if start_date else get_default_date_range()[0]
            end_date = parse_date_input(end_date) if end_date else india_now()

        start_date, end_date = validate_date_range(start_date, end_date)
        start_str = start_date.strftime("%Y-%m-%d")
        end_str = end_date.strftime("%Y-%m-%d")
        scheme_codes = [str(c) for c in scheme_codes]
        scheme_code_set = set(scheme_codes)
        newly_discovered_codes = set(newly_discovered_codes or [])

        is_full_refresh = (refresh_mode == "Full Refresh")
        new_frames: List[pd.DataFrame] = []
        self._normalize_nav_cache_dates()

        amfi_schemes, latest_amfi_date = self.api.get_amfi_nav_all()
        if not amfi_schemes:
            raise RuntimeError("AMFI NAVAll.txt returned no schemes; refusing to publish stale NAV data.")
        latest_amfi_date = self._as_iso_date(latest_amfi_date)
        # Liquid and overnight funds can already carry NAVs dated a few days ahead
        # of the India calendar day. Keep those published AMFI dates in range.
        if latest_amfi_date and latest_amfi_date > end_str:
            ahead_days = (
                datetime.strptime(latest_amfi_date, "%Y-%m-%d")
                - datetime.strptime(end_str, "%Y-%m-%d")
            ).days
            if 0 < ahead_days <= 7:
                print(
                    f"Extending NAV end date from {end_str} to AMFI latest {latest_amfi_date} "
                    "so ahead-of-calendar liquid NAVs are kept."
                )
                end_str = latest_amfi_date
        effective_end = min(end_str, latest_amfi_date) if latest_amfi_date else end_str

        cache_empty = self.cache.nav_cache_df is None or self.cache.nav_cache_df.empty
        bootstrap_from_amfi = is_full_refresh or cache_empty
        sparse_history_codes: List[str] = []

        if bootstrap_from_amfi:
            print("Bootstrapping NAV history from AMFI bulk reports instead of mfapi.in...")
            bulk_frames, bulk_succeeded = self._download_amfi_bulk_range(
                datetime.strptime(start_str, "%Y-%m-%d"),
                datetime.strptime(effective_end, "%Y-%m-%d"),
                scheme_code_set,
                progress_callback=progress_callback,
            )
            new_frames.extend(bulk_frames)
        else:
            max_cached_date = self._as_iso_date(self.cache.nav_cache_df["NAV_Date"].max())
            stale_codes = self._stale_scheme_codes(scheme_codes, amfi_schemes, scheme_code_set)
            bulk_succeeded = True
            sparse_history_codes = self._sparse_history_codes(scheme_codes, amfi_schemes, latest_amfi_date)
            if sparse_history_codes:
                print(
                    f"NAV cache history looks incomplete; backfilling {len(sparse_history_codes):,} "
                    "scheme(s) via mfapi.in..."
                )
            elif stale_codes or (max_cached_date and latest_amfi_date and max_cached_date < effective_end):
                gap_start = max_cached_date or start_str
                gap_start_dt = datetime.strptime(gap_start, "%Y-%m-%d") + timedelta(days=1)
                gap_end_dt = datetime.strptime(effective_end, "%Y-%m-%d")
                if gap_start_dt <= gap_end_dt:
                    if not self._has_intermediate_weekdays(gap_start_dt, gap_end_dt):
                        print(f"Daily fast-path: appending latest AMFI NAVs through {effective_end}...")
                    else:
                        bulk_frames, bulk_succeeded = self._download_amfi_bulk_range(
                            gap_start_dt,
                            gap_end_dt,
                            scheme_code_set,
                            progress_callback=progress_callback,
                        )
                        new_frames.extend(bulk_frames)
                else:
                    print(
                        f"NAV cache has latest stored date {max_cached_date}, "
                        f"but {len(stale_codes)} scheme(s) still lag AMFI."
                    )
            else:
                print(
                    f"NAV cache is already up to date "
                    f"(latest cached: {max_cached_date}, AMFI latest: {latest_amfi_date})."
                )

        snapshot_df = self._amfi_snapshot_df(amfi_schemes, scheme_code_set, start_str, end_str)
        if not snapshot_df.empty:
            print(f"Overlaying {len(snapshot_df):,} latest AMFI NAVAll.txt rows...")
            new_frames.append(snapshot_df)

        oldest_synced = getattr(self.cache, "oldest_synced_date", "9999-12-31")
        need_older_history = start_str < oldest_synced
        mfapi_codes: List[str] = []
        if newly_discovered_codes:
            mfapi_codes.extend(c for c in newly_discovered_codes if c in scheme_code_set)
        if not bootstrap_from_amfi:
            mfapi_codes.extend(sparse_history_codes)

        if bootstrap_from_amfi:
            covered = set()
            for frame in new_frames:
                if frame is not None and not frame.empty:
                    covered.update(frame["Scheme_Code"].astype(str).unique())
            missing_history = [code for code in scheme_codes if code not in covered]
            if missing_history:
                print(f"{len(missing_history)} scheme(s) missing from AMFI bulk history; backfilling via mfapi.in...")
                mfapi_codes.extend(missing_history)
            if not bulk_succeeded and not covered:
                print("AMFI bulk bootstrap failed; falling back to mfapi.in for full history.")
                mfapi_codes.extend(scheme_codes)
        else:
            # Merge snapshot/bulk first so the stale check sees AMFI overlays.
            preview_cache = self.cache.nav_cache_df
            if new_frames:
                preview_cache = pd.concat([preview_cache, *new_frames], ignore_index=True)
                preview_cache["Scheme_Code"] = preview_cache["Scheme_Code"].astype(str)
                preview_cache["NAV_Date"] = preview_cache["NAV_Date"].map(self._as_iso_date)
                preview_cache.drop_duplicates(subset=["Scheme_Code", "NAV_Date"], keep="last", inplace=True)
            original_cache = self.cache.nav_cache_df
            self.cache.nav_cache_df = preview_cache
            still_stale = self._stale_scheme_codes(scheme_codes, amfi_schemes, scheme_code_set)
            self.cache.nav_cache_df = original_cache
            if still_stale:
                print(f"{len(still_stale)} scheme(s) still lag AMFI after bulk/snapshot; falling back to mfapi.in...")
                mfapi_codes.extend(still_stale)

        if need_older_history:
            print(f"Requested start_date ({start_str}) predates oldest_synced_date ({oldest_synced}); backfilling via mfapi.in...")
            mfapi_codes.extend(scheme_codes)

        mfapi_codes = list(dict.fromkeys(mfapi_codes))
        if mfapi_codes:
            mfapi_df = self._fetch_schemes_via_mfapi(mfapi_codes, progress_callback=progress_callback)
            if not mfapi_df.empty:
                new_frames.append(mfapi_df)
            # Re-apply AMFI snapshot so mfapi lag cannot overwrite the latest published NAVs.
            if not snapshot_df.empty:
                new_frames.append(snapshot_df)

        # ------------------------------------------------------------------
        # Merge new records into cache (single dedup, save only if dirty)
        # ------------------------------------------------------------------
        if new_frames:
            combined_new = pd.concat(new_frames, ignore_index=True)
            combined_new["Scheme_Code"] = combined_new["Scheme_Code"].astype(str)
            combined_new["NAV_Date"] = combined_new["NAV_Date"].map(self._as_iso_date)
            combined_new["NAV"] = pd.to_numeric(combined_new["NAV"], errors="coerce")
            combined_new = combined_new.dropna(subset=["NAV_Date", "NAV"])

            if not combined_new.empty:
                self.cache.increment_cache_stat("new_data", len(combined_new))
                if self.cache.nav_cache_df.empty:
                    merged = combined_new
                else:
                    merged = pd.concat([self.cache.nav_cache_df, combined_new], ignore_index=True)
                merged.drop_duplicates(subset=["Scheme_Code", "NAV_Date"], keep="last", inplace=True)
                self.cache.nav_cache_df = merged
                self.cache.nav_dirty = True

        # Update oldest_synced_date if we expanded history backwards
        oldest_synced = getattr(self.cache, "oldest_synced_date", "9999-12-31")
        if start_str < oldest_synced:
            self.cache.oldest_synced_date = start_str
            self.cache.nav_dirty = True

        # Persist caches (no-op if unchanged)
        self.cache.save_nav_cache()
        self.cache.save_metadata_cache()

        # Filter to requested date range and scheme codes
        if not self.cache.nav_cache_df.empty:
            mask = (
                (self.cache.nav_cache_df["NAV_Date"] >= start_str)
                & (self.cache.nav_cache_df["NAV_Date"] <= end_str)
                & (self.cache.nav_cache_df["Scheme_Code"].isin(scheme_code_set))
            )
            return self.cache.nav_cache_df.loc[mask]

        return pd.DataFrame(columns=["Scheme_Code", "NAV_Date", "NAV"])
