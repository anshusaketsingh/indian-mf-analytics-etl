"""
Creator: @Saket
Email: anshusaketsingh@gmail.com
"""

import re
import threading
import time
from datetime import datetime
from typing import Dict, List, Optional, Tuple

import pandas as pd
import requests
from requests.adapters import HTTPAdapter

# Monkey-patch requests.Session to guarantee a timeout.
# This prevents threads from hanging infinitely if the computer goes to sleep
# or a TCP connection is silently dropped, which causes the pipeline to stall.
_original_request = requests.Session.request


def _patched_request(self, method, url, **kwargs):
    if "timeout" not in kwargs:
        kwargs["timeout"] = 20.0
    return _original_request(self, method, url, **kwargs)


requests.Session.request = _patched_request


_AMFI_NAV_ALL_URLS = (
    "https://www.amfiindia.com/spages/NAVAll.txt",
    "https://portal.amfiindia.com/spages/NAVAll.txt",
)
_AMFI_BULK_HISTORY_URL = "https://portal.amfiindia.com/DownloadNAVHistoryReport_Po.aspx"
_MFAPI_BASE_URL = "https://api.mfapi.in/mf/"


class MftoolWrapper:
    """High-throughput, thread-safe API wrapper for AMFI bulk feeds and mfapi.in."""

    def __init__(self, api_delay: float = 0.0, max_workers: int = 30):
        self.api_delay = api_delay
        self.max_workers = max_workers
        self._lock = threading.Lock()

        # Pooled HTTP session sized to match worker concurrency
        pool_size = max(20, max_workers + 10)
        self.session = requests.Session()
        adapter = HTTPAdapter(pool_connections=pool_size, pool_maxsize=pool_size)
        self.session.mount("https://", adapter)
        self.session.mount("http://", adapter)
        self.session.headers.update({
            "User-Agent": (
                "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/124.0.0.0 Safari/537.36"
            ),
            "Accept-Encoding": "gzip, deflate",
        })

        # In-memory per-run caches so we never fetch the same resource twice
        self._amfi_nav_all_cache: Optional[Tuple[Dict[str, dict], Optional[str]]] = None
        self._prefetched_nav: Dict[str, List[dict]] = {}

    # ------------------------------------------------------------------
    # Low-level HTTP helper with exponential backoff on errors only
    # ------------------------------------------------------------------
    def _get_with_retry(self, url: str, timeout: float = 20.0, max_retries: int = 6) -> requests.Response:
        last_exc = None
        for attempt in range(max_retries):
            if self.api_delay > 0:
                time.sleep(self.api_delay)
            try:
                resp = self.session.get(url, timeout=timeout)
                if resp.status_code == 429 or resp.status_code >= 500:
                    raise requests.HTTPError(f"HTTP {resp.status_code}", response=resp)
                resp.raise_for_status()
                return resp
            except Exception as e:
                last_exc = e
                if attempt < max_retries - 1:
                    retry_after = None
                    response = getattr(e, "response", None)
                    if response is not None:
                        retry_after = response.headers.get("Retry-After")
                    if retry_after and str(retry_after).isdigit():
                        time.sleep(min(30.0, float(retry_after)))
                    elif response is not None and response.status_code == 429:
                        time.sleep(min(30.0, 2.0 * (2 ** attempt)))
                    else:
                        time.sleep(0.5 * (2 ** attempt))
        raise last_exc

    # ------------------------------------------------------------------
    # AMFI NAVAll.txt (All schemes latest snapshot in 1 HTTP request)
    # ------------------------------------------------------------------
    def get_amfi_nav_all(self, force_refresh: bool = False) -> Tuple[Dict[str, dict], Optional[str]]:
        """
        Fetch and parse AMFI's NAVAll.txt in a single HTTP request.

        Returns:
            (schemes_by_code, latest_date_str)
            where schemes_by_code[code] = {
                "code", "scheme_name", "raw_name", "fund_house",
                "scheme_type", "scheme_category", "nav", "date" (YYYY-MM-DD)
            }
        """
        with self._lock:
            if self._amfi_nav_all_cache is not None and not force_refresh:
                return self._amfi_nav_all_cache

        resp = None
        last_exc = None
        for url in _AMFI_NAV_ALL_URLS:
            try:
                candidate = self._get_with_retry(url, timeout=30.0)
                if candidate.text and "Scheme Code" in candidate.text:
                    resp = candidate
                    break
                last_exc = RuntimeError(f"AMFI NAVAll response from {url} was empty or unexpected")
            except Exception as exc:
                last_exc = exc
                print(f"Warning: AMFI NAVAll fetch failed from {url}: {exc}")
        if resp is None:
            raise RuntimeError(f"Unable to download AMFI NAVAll.txt: {last_exc}")
        lines = resp.text.splitlines()

        schemes: Dict[str, dict] = {}
        current_scheme_type = "Unknown"
        current_scheme_category = "Unknown"
        current_fund_house = "Unknown"

        # Detect column layout from header row (AMFI supports 6-col and 8-col formats)
        has_plan_option = False
        date_parse_cache: Dict[str, Optional[str]] = {}
        max_date: Optional[str] = None

        category_re = re.compile(r"^(.+?)\((.+)\)\s*$")

        for raw_line in lines:
            line = raw_line.strip()
            if not line:
                continue

            if ";" not in line:
                # Section header: either "Open Ended Schemes(Category)" or Fund House name
                m = category_re.match(line)
                if m and ("Scheme" in m.group(1) or "Interval" in m.group(1)):
                    current_scheme_type = m.group(1).strip()
                    current_scheme_category = m.group(2).strip()
                else:
                    current_fund_house = line
                continue

            parts = line.split(";")
            if parts[0].strip().lower() == "scheme code":
                has_plan_option = len(parts) >= 8 and "plan" in parts[4].lower()
                continue

            code = parts[0].strip()
            if not code or not code.isdigit():
                continue

            if has_plan_option and len(parts) >= 8:
                base_name = parts[3].strip()
                plan = parts[4].strip()
                option = parts[5].strip()
                nav_str = parts[6].strip()
                date_raw = parts[7].strip()
                name_parts = [p for p in (base_name, plan, option) if p and p != "-"]
                raw_name = " - ".join(name_parts)
            elif len(parts) >= 6:
                base_name = parts[3].strip()
                raw_name = base_name
                nav_str = parts[4].strip()
                date_raw = parts[5].strip()
            else:
                continue

            # Fast cached date parsing
            if date_raw not in date_parse_cache:
                parsed_dt = None
                for fmt in ("%d-%b-%Y", "%d-%m-%Y", "%Y-%m-%d"):
                    try:
                        parsed_dt = datetime.strptime(date_raw, fmt).strftime("%Y-%m-%d")
                        break
                    except ValueError:
                        continue
                date_parse_cache[date_raw] = parsed_dt

            nav_date = date_parse_cache[date_raw]
            if nav_date and (max_date is None or nav_date > max_date):
                max_date = nav_date

            try:
                nav_val = float(nav_str)
            except (ValueError, TypeError):
                nav_val = None

            schemes[code] = {
                "code": code,
                "scheme_name": base_name,
                "raw_name": raw_name,
                "fund_house": current_fund_house,
                "scheme_type": current_scheme_type,
                "scheme_category": current_scheme_category,
                "nav": nav_val,
                "date": nav_date,
            }

        with self._lock:
            self._amfi_nav_all_cache = (schemes, max_date)
        return schemes, max_date

    def get_scheme_codes(self) -> dict:
        """Fetch all scheme codes mapping to their names via AMFI NAVAll.txt."""
        schemes, _ = self.get_amfi_nav_all()
        return {code: info["raw_name"] for code, info in schemes.items()}

    # ------------------------------------------------------------------
    # AMFI Bulk Historical NAV (All schemes for a date range in 1 request)
    # ------------------------------------------------------------------
    def get_amfi_bulk_nav_history(self, start_date: str, end_date: str) -> pd.DataFrame:
        """
        Download bulk historical NAVs for ALL Indian mutual funds between
        start_date and end_date (YYYY-MM-DD) using AMFI's bulk report endpoint.
        """
        frm_dt = datetime.strptime(start_date, "%Y-%m-%d").strftime("%d-%b-%Y")
        to_dt = datetime.strptime(end_date, "%Y-%m-%d").strftime("%d-%b-%Y")
        url = f"{_AMFI_BULK_HISTORY_URL}?frmdt={frm_dt}&todt={to_dt}"

        resp = self._get_with_retry(url, timeout=60.0)
        lines = resp.text.splitlines()

        codes: List[str] = []
        dates: List[str] = []
        navs: List[float] = []
        date_parse_cache: Dict[str, Optional[str]] = {}

        nav_idx = -2
        date_idx = -1

        for line in lines:
            if ";" not in line:
                continue
            parts = line.split(";")
            first = parts[0].strip()
            if first == "Scheme Code":
                # Dynamically locate Net Asset Value and Date columns
                lower_hdr = [p.strip().lower() for p in parts]
                if "net asset value" in lower_hdr:
                    nav_idx = lower_hdr.index("net asset value")
                if "date" in lower_hdr:
                    date_idx = lower_hdr.index("date")
                continue

            if not first or not first.isdigit():
                continue

            try:
                nav_val = float(parts[nav_idx])
            except (ValueError, IndexError):
                continue

            try:
                date_raw = parts[date_idx].strip()
            except IndexError:
                continue

            if date_raw not in date_parse_cache:
                parsed = None
                for fmt in ("%d-%b-%Y", "%d-%m-%Y", "%Y-%m-%d"):
                    try:
                        parsed = datetime.strptime(date_raw, fmt).strftime("%Y-%m-%d")
                        break
                    except ValueError:
                        continue
                date_parse_cache[date_raw] = parsed

            nav_date = date_parse_cache[date_raw]
            if nav_date:
                codes.append(first)
                dates.append(nav_date)
                navs.append(nav_val)

        if not codes:
            return pd.DataFrame(columns=["Scheme_Code", "NAV_Date", "NAV"])

        return pd.DataFrame({
            "Scheme_Code": codes,
            "NAV_Date": dates,
            "NAV": navs,
        })

    # ------------------------------------------------------------------
    # Direct mfapi.in calls (pooled, no mftool overhead, single-call reuse)
    # ------------------------------------------------------------------
    def get_scheme_full_json(self, code: str) -> Optional[dict]:
        """Fetch raw JSON (meta + full historical data) for a scheme from api.mfapi.in."""
        url = f"{_MFAPI_BASE_URL}{code}"
        try:
            resp = self._get_with_retry(url, timeout=20.0)
            data = resp.json()
            if isinstance(data, dict) and data.get("meta"):
                return data
            return None
        except Exception:
            return None

    def stash_prefetched_nav(self, code: str, nav_list: List[dict]) -> None:
        """Cache raw NAV list from a metadata fetch so NavFetcher avoids a second HTTP call."""
        if nav_list:
            with self._lock:
                self._prefetched_nav[str(code)] = nav_list

    def pop_prefetched_nav(self, code: str) -> Optional[List[dict]]:
        """Retrieve and remove prefetched NAV list if available."""
        with self._lock:
            return self._prefetched_nav.pop(str(code), None)

    def get_scheme_details(self, code: str) -> Optional[dict]:
        """Fetch detailed metadata for a specific scheme code (and stash its NAV history)."""
        payload = self.get_scheme_full_json(str(code))
        if not payload:
            return None

        meta = payload.get("meta", {})
        data_list = payload.get("data") or []
        if data_list:
            self.stash_prefetched_nav(str(code), data_list)

        return {
            "fund_house": meta.get("fund_house", ""),
            "scheme_type": meta.get("scheme_type", ""),
            "scheme_category": meta.get("scheme_category", ""),
            "scheme_code": meta.get("scheme_code", code),
            "scheme_name": meta.get("scheme_name", ""),
            "scheme_start_date": data_list[-1] if data_list else "",
        }

    def get_scheme_historical_nav(self, code: str, as_Dataframe: bool = True):
        """Fetch the entire historical NAV series for a scheme."""
        code_str = str(code)
        data_list = self.pop_prefetched_nav(code_str)
        if data_list is None:
            payload = self.get_scheme_full_json(code_str)
            if not payload:
                return None
            data_list = payload.get("data") or []

        if not data_list:
            return None
        if as_Dataframe:
            return pd.DataFrame(data_list)
        return data_list
