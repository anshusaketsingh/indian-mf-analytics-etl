"""
Creator: @Saket
Email: anshusaketsingh@gmail.com
"""

import streamlit as st
import datetime
import json
import sys
import time
from pathlib import Path

# Ensure src is accessible
project_root = Path(__file__).parent.parent
sys.path.append(str(project_root))

from src.orchestrator import DataPipeline, STANDARD_OUTPUT_BASENAME
from src.core.holidays import IndianStockHolidayScraper
from src.exporters.base import get_temp_path, commit_with_backup

st.set_page_config(page_title="Indian Mutual Fund Analytics ETL", layout="centered")

st.title("Indian Mutual Fund Analytics ETL")
st.write("Extract NAV data and Stock Market Holidays.")

# Options
extract_nav = st.checkbox("Extract NAV Data", value=True)
extract_holidays = st.checkbox("Extract Stock Market Holidays", value=True)

refresh_mode = st.radio(
    "Refresh Mode",
    ["Partial Refresh", "Full Refresh"],
    help="Partial Refresh: Fast incremental update using AMFI bulk feeds. Full Refresh: Ignores the cache and fetches all data from the API."
)

meta_file = project_root / "data" / "nav_cache_metadata.json"
last_refresh_str = "Never"
if meta_file.exists():
    try:
        with open(meta_file, "r") as f:
            meta = json.load(f)
            if "last_updated" in meta:
                last_dt = datetime.datetime.fromisoformat(meta["last_updated"])
                last_refresh_str = last_dt.strftime("%Y-%m-%d %H:%M:%S")
    except Exception:
        pass

if refresh_mode == "Partial Refresh":
    st.caption(f"**Last Cache Refresh**: {last_refresh_str}")
    cache_freshness_hours = st.number_input(
        "Cache Freshness Threshold (hours)",
        min_value=0, max_value=168, value=3, step=1,
        help="If the cache was fully refreshed within these many hours, skips querying known missing schemes. 3 hours is recommended."
    )
else:
    cache_freshness_hours = 3


# Dates
col1, col2 = st.columns(2)
with col1:
    start_date = st.date_input("Start Date", datetime.date(2007, 1, 1), min_value=datetime.date(2007, 1, 1), max_value=datetime.date.today(), format="DD/MM/YYYY")
with col2:
    end_date = st.date_input("End Date", datetime.date.today(), min_value=datetime.date(2007, 1, 1), max_value=datetime.date.today(), format="DD/MM/YYYY")

# Formats
export_formats = st.multiselect(
    "Export Formats (NAV)",
    ["parquet", "hyper", "csv", "sqlite"],
    default=["parquet"]
)

if st.button("Start Extraction"):
    if not extract_nav and not extract_holidays:
        st.warning("Please select at least one operation to perform.")
    else:
        st.write("### Progress")
        df = None  # Initialize holidays DataFrame for the NAV pipeline

        # Write directly to output/ with standard filename + 1 prior-run backup
        run_output_dir = project_root / "output"
        run_output_dir.mkdir(parents=True, exist_ok=True)

        hol_progress_text = st.empty()
        hol_progress = st.empty()

        meta_progress_text = st.empty()
        meta_progress = st.empty()

        nav_progress_text = st.empty()
        nav_progress = st.empty()

        if extract_holidays:
            hol_progress_text.text("Sensex Holidays: 0%")
            h_bar = hol_progress.progress(0.0)

            with st.spinner("Extracting Sensex Holidays..."):
                h_bar.progress(0.5)
                hol_progress_text.text("Sensex Holidays: Fetching...")

                scraper = IndianStockHolidayScraper()
                scraper.refresh_names()

                s_date = start_date.strftime("%Y-%m-%d")
                e_date = end_date.strftime("%Y-%m-%d")

                df = scraper.get_holidays_dataframe(start_date=s_date, end_date=e_date)
                if not df.empty:
                    if "csv" in export_formats:
                        target = run_output_dir / "Sensex_Holidays.csv"
                        tmp = get_temp_path(target)
                        df.to_csv(str(tmp), index=False)
                        commit_with_backup(tmp, target)
                    # When NAV extraction is also enabled, ParquetExporter writes Indian_Sensex_Holiday.parquet
                    if "parquet" in export_formats and not extract_nav:
                        target = run_output_dir / "Indian_Sensex_Holiday.parquet"
                        tmp = get_temp_path(target)
                        df.to_parquet(str(tmp), engine="pyarrow", index=False)
                        commit_with_backup(tmp, target)

                h_bar.progress(1.0)
                hol_progress_text.text("Sensex Holidays: Complete!")

        if extract_nav:
            meta_progress_text.text("Metadata: 0%")
            m_bar = meta_progress.progress(0)

            nav_progress_text.text("NAV: 0%")
            n_bar = nav_progress.progress(0)

            start_time = time.time()

            def combined_cb(current, total, desc):
                if total > 0:
                    pct = min(1.0, current / total)
                    if "Metadata" in desc:
                        m_bar.progress(pct)
                        meta_progress_text.text(f"Metadata: {current}/{total} ({(pct*100):.1f}%)")
                    elif "NAV" in desc:
                        n_bar.progress(pct)
                        elapsed = time.time() - start_time
                        if current > 0:
                            eta_seconds = (elapsed / current) * (total - current)
                            eta_mins = int(eta_seconds // 60)
                            eta_secs = int(eta_seconds % 60)
                            nav_progress_text.text(f"NAV: {current}/{total} ({(pct*100):.1f}%) | ETA: {eta_mins}m {eta_secs}s")
                        else:
                            nav_progress_text.text(f"NAV: {current}/{total} ({(pct*100):.1f}%) | ETA: Calculating...")

            with st.spinner("Extracting NAV Data..."):
                pipeline = DataPipeline(max_workers=30, output_dir=str(run_output_dir))
                pipeline.run(
                    start_date=start_date.strftime("%Y-%m-%d"),
                    end_date=end_date.strftime("%Y-%m-%d"),
                    output_formats=export_formats,
                    progress_callback=combined_cb,
                    holidays_df=df if extract_holidays else None,
                    refresh_mode=refresh_mode,
                    cache_freshness_hours=cache_freshness_hours,
                )
            m_bar.progress(1.0)
            meta_progress_text.text("Metadata: Complete!")
            n_bar.progress(1.0)
            nav_progress_text.text("NAV: Complete!")

        st.success(
            f"Extraction Finished Successfully! Current file saved to "
            f"`output/{STANDARD_OUTPUT_BASENAME}.<format>` (previous run rotated to `_backup`)."
        )
