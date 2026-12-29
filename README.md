# Indian Mutual Fund Analytics ETL

A high-throughput Python ETL & analytics pipeline for Indian mutual fund NAV data and stock market holidays. Uses AMFI bulk feeds, a `pyarrow`-backed Parquet caching engine, and native Tableau Hyper bulk ingestion to process 17M+ historical NAV records in seconds and export ready-to-use datasets for Tableau, Power BI, Parquet, SQLite, or CSV.

---

## 🌟 Key Features

* **Lightning-Fast Parquet Caching:** Caches over 12,000+ mutual funds and millions of rows of historical NAV locally to drastically reduce API loads.
* **Intelligent Data Enrichment:** Automatically cleans and parses raw government AMFI metadata into business-ready dimensions:
  * **Asset Class & Category:** Classifies funds into `Equity`, `Debt`, `Hybrid`, etc., and extracts precise sub-categories (e.g. `Large Cap Fund`).
  * **Clean Naming:** Automatically strips noise (e.g. "Retail Option Growth") from the `Scheme_Name` using smart Title-casing while retaining the `Raw_Scheme_Name` for reference.
  * **Plan Properties:** Accurately detects `Investment_Plan` (Direct / Regular / ETF) and `Plan_Type` (Growth / IDCW / Bonus).
* **Trailing Return Engine:** Automatically looks backwards in time to intelligently inject historical exact-date matching NAVs (`1_Month_Ago_NAV`, `1_Year_Ago_NAV`, `5_Year_Ago_NAV`, etc.) directly into the metadata. This accounts for weekends/holidays and allows you to effortlessly calculate YoY returns in Tableau without complex LOD expressions.
* **Star-Schema Parquet Export (Default):** Generates production-ready, Snappy-compressed `.parquet` files (`Indian_MF_Analytics_NAV.parquet`, `MutualFund_Metadata.parquet`, and `Indian_Sensex_Holiday.parquet`) with typed dates and numerics for Tableau, Power BI, DuckDB, and Python. Tableau `.hyper`, SQLite, and CSV remain available as optional formats.

---

## Project Structure

```
indian-mf-analytics-etl/
├── src/
│   ├── app.py                         # Streamlit GUI entry point
│   ├── main.py                        # Primary CLI entry point
│   ├── orchestrator.py                # Mutual fund data pipeline orchestrator
│   ├── core/                          # API, Caching, Fetchers, and Holidays logic
│   └── exporters/                     # Modular export engines (Hyper, CSV, Parquet, SQLite)
├── data/                              # Auto-generated cache files (gitignored)
│   ├── nav_data_cache.parquet         # High-speed historical NAV cache (PyArrow)
│   ├── scheme_metadata_cache.parquet  # High-speed fund metadata cache (PyArrow)
│   ├── holiday_names.json             # Persisted NSE holiday names
│   ├── nav_cache_metadata.json        # NAV cache freshness tracker
│   └── scheme_cache_metadata.json     # Scheme cache tracker
├── output/                            # Final datasets (gitignored; keeps current + 1 backup)
│   ├── Indian_MF_Analytics_NAV.parquet         # Current NAV fact table (standard name for BI tools)
│   ├── MutualFund_Metadata.parquet             # Enriched fund metadata, returns, CAGR, SIP & XIRR
│   ├── Indian_Sensex_Holiday.parquet           # Stock market trading holidays
│   └── *_backup.parquet                        # Prior run backups
├── .venv/                             # Local virtual environment (gitignored)
├── requirements.txt
└── .gitignore
```

---

## Setup

```bash
# 1. Create and activate the virtual environment
python3 -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\activate

# 2. Install dependencies
pip install -r requirements.txt
```

---

## Running

### Launching the Graphical User Interface (GUI)

The easiest way to use the tracker is via the interactive web UI:

```bash
python src/main.py
# (Or manually: python -m streamlit run src/app.py)
```

### Command Line Interface (CLI)

Use the `src/main.py` entry point to trigger the optimized mutual fund extractor. It natively tracks progress using `tqdm` and leverages a 15-day freshness window on the Parquet cache to skip redundant API calls.

```bash
# Export as star-schema Parquet (default)
python src/main.py --start-date 2007-01-01

# Export as Tableau Hyper and CSV starting from 2020
python src/main.py --format hyper csv --start-date 2020-01-01
```

**Available Arguments:**
- `--start-date`: Start date (YYYY-MM-DD). Defaults to Jan 1st of the current year.
- `--end-date`: End date (YYYY-MM-DD). Defaults to today.
- `--format`: Desired output format(s). Valid options: `parquet` (default), `hyper`, `csv`, `sqlite`.
- `--workers`: Number of parallel API threads (default: 30).

## System Flowchart

Here is a visual representation of how execution flows through the codebase when an extraction is triggered:

```mermaid
flowchart TD
    A([User Input]) --> B{Entry Point}
    B -->|GUI| C["src/app.py (Web Interface & Parameters)"]
    B -->|CLI| D["src/main.py (Terminal Interface & Args)"]
    
    C --> E[Initialize Run]
    D --> E
    
    E --> F["src/core/holidays.py (Scrapes NSE/BSE Calendars)"]
    F -->|Generate File| G[(Sensex_Holidays)]
    
    F --> H["src/orchestrator.py (Manages Extraction Pipeline)"]
    H --> I["src/core/fetchers.py (Coordinates Meta & NAV Fetching)"]
    
    I --> J{Cache Check}
    J -->|Hit| K["src/core/cache.py (High-Speed Parquet Data Store)"]
    J -->|Miss| L["src/core/api.py (Rate-Limited AMFI API Wrapper)"]
    L -->|Save New Data| K
    
    K --> M["src/orchestrator.py (Metadata Enrichment Engine)"]
    
    M -->|Data Ready| N["src/exporters/ (Format-Specific Data Generators)"]
    N -->|Generate File| O[(Unified DB / Output Files)]
```

---

## Dependencies

| Package | Purpose |
|---|---|
| `mftool` | AMFI NAV data |
| `pyarrow` | Multi-threaded Parquet cache I/O & Hyper bulk staging |
| `tableauhyperapi` | Tableau Hyper file export |
| `pandas` | Core data processing |
| `tqdm` | Native terminal progress bars |
| `exchange-calendars` | NSE/BSE trading calendar (XBOM) |
| `requests` | HTTP calls to NSE live API |

---

## Running in the Cloud (GitHub Actions)

The repository includes [`.github/workflows/etl_pipeline.yml`](.github/workflows/etl_pipeline.yml) so the pipeline runs automatically on GitHub without needing a local machine:

- **Schedule:** Mon–Fri at **11:30 PM IST** (`18:00 UTC`), plus a manual **Run workflow** trigger in the GitHub Actions tab (`Partial Refresh` or `Full Refresh`).
- **Incremental Cache:** Persists `data/` via GitHub Actions Cache so daily runs finish in under a minute.
- **Output Hosting:** Publishes the star-schema Parquet files + `manifest.json` to a rolling **`latest-data`** GitHub Release with stable URLs:
  - `https://github.com/anshusaketsingh/indian-mf-analytics-etl/releases/download/latest-data/Indian_MF_Analytics_NAV.parquet`
  - `https://github.com/anshusaketsingh/indian-mf-analytics-etl/releases/download/latest-data/MutualFund_Metadata.parquet`
  - `https://github.com/anshusaketsingh/indian-mf-analytics-etl/releases/download/latest-data/Indian_Sensex_Holiday.parquet`
  - `https://github.com/anshusaketsingh/indian-mf-analytics-etl/releases/download/latest-data/manifest.json`

## Cache Behaviour

The system uses a highly optimized, accumulative Parquet caching architecture in the `data/` directory.

- **Speed:** Caching allows repeated executions to drop from ~30 minutes down to just a few seconds.
- **Freshness:** The pipeline automatically tracks cache staleness via `cache_metadata.json` and skips the AMFI API entirely if data was fetched in the last 15 days.
- **Persistence:** Historical NAV values never change. The cache acts as an append-only time series and does not require manual invalidation.
