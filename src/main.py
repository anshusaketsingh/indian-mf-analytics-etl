"""
Creator: @Saket
Email: anshusaketsingh@gmail.com
"""

import argparse
import os
import sys
import subprocess
from pathlib import Path

# Ensure the root project directory is on the path so we can import 'src'
project_root = Path(__file__).parent.parent
sys.path.append(str(project_root))

# Automatically use the virtual environment Python locally to prevent ModuleNotFoundErrors.
# In CI environments (e.g., GitHub Actions), use the active Python environment directly.
venv_dir = project_root / ".venv"
venv_python = venv_dir / "bin" / "python"

if not os.environ.get("CI"):
    if not venv_python.exists():
        print("Virtual environment not found. Creating '.venv' automatically...")
        subprocess.check_call([sys.executable, "-m", "venv", str(venv_dir)])
        print("Installing dependencies from requirements.txt...")
        subprocess.check_call([
            str(venv_python), "-m", "pip", "install", "-r", str(project_root / "requirements.txt")
        ])
        print("Setup complete! Launching pipeline...\n")

    if sys.prefix != str(venv_dir):
        sys.exit(subprocess.call([str(venv_python)] + sys.argv))

from src.orchestrator import DataPipeline
from src.exporters.base import get_temp_path, commit_with_backup


def main():

    # Launch GUI if no arguments are provided
    if len(sys.argv) == 1:
        print("Launching Streamlit GUI...")
        app_path = project_root / "src" / "app.py"
        sys.exit(subprocess.call([str(venv_python), "-m", "streamlit", "run", str(app_path)]))

    parser = argparse.ArgumentParser(description="Indian Mutual Fund Analytics ETL — Data Extractor & Exporter")
    parser.add_argument(
        "--start-date",
        type=str,
        help="Start date (YYYY-MM-DD). Defaults to Jan 1st of current year.",
        default=None
    )
    parser.add_argument(
        "--end-date",
        type=str,
        help="End date (YYYY-MM-DD). Defaults to today.",
        default=None
    )
    parser.add_argument(
        "--format",
        nargs="+",
        choices=["parquet", "hyper", "csv", "sqlite"],
        default=["parquet"],
        help="Output format(s) to generate. Defaults to parquet. You can specify multiple."
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=30,
        help="Number of threads for parallel API extraction."
    )
    parser.add_argument(
        "--refresh-mode",
        type=str,
        choices=["Partial Refresh", "Full Refresh"],
        default="Partial Refresh",
        help="Refresh mode: Partial Refresh (fast incremental) or Full Refresh (wipe cache)."
    )

    args = parser.parse_args()

    from datetime import datetime
    # Save directly into output/ using standard filename + 1 prior-run backup
    output_dir = project_root / "output"
    output_dir.mkdir(parents=True, exist_ok=True)
    print(f"Saving outputs to {output_dir} (standard file + prior run backup)")

    print("\n======================================================================")
    print("EXTRACTING STOCK MARKET HOLIDAYS")
    print("======================================================================")
    from src.core.holidays import IndianStockHolidayScraper

    scraper = IndianStockHolidayScraper()
    scraper.refresh_names()

    s_date = args.start_date if args.start_date else "2007-01-01"
    e_date = args.end_date if args.end_date else f"{datetime.now().year}-12-31"

    df = scraper.get_holidays_dataframe(start_date=s_date, end_date=e_date)
    if df.empty:
        print("ETL failed: stock market holiday calendar is empty.")
        sys.exit(1)

    if not df.empty:
        if "csv" in args.format:
            target = output_dir / "Sensex_Holidays.csv"
            tmp = get_temp_path(target)
            df.to_csv(str(tmp), index=False)
            commit_with_backup(tmp, target)

    pipeline = DataPipeline(max_workers=args.workers, output_dir=str(output_dir))
    ok = pipeline.run(
        start_date=args.start_date,
        end_date=args.end_date,
        output_formats=args.format,
        holidays_df=df,
        refresh_mode=args.refresh_mode,
    )
    required = [
        output_dir / "manifest.json",
        output_dir / "Indian_MF_Analytics_NAV.parquet",
        output_dir / "MutualFund_Metadata.parquet",
        output_dir / "Indian_Sensex_Holiday.parquet",
    ]
    missing = [str(path.name) for path in required if not path.exists() or path.stat().st_size == 0]
    if not ok or missing:
        if missing:
            print(f"ETL failed: missing output file(s): {', '.join(missing)}")
        sys.exit(1)


if __name__ == "__main__":
    main()
