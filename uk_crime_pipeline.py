import os
import glob
import shutil
import logging
import json
import csv
import re
import subprocess
import threading
import argparse
from pathlib import Path
from datetime import datetime
from dotenv import load_dotenv
import pandas as pd
import numpy as np
import schedule
import time

# ── ENVIRONMENT VARIABLES ─────────────────────────────────────────────────────

# Load .env file if present — keeps config out of source code
load_dotenv()

DATA_DIR    = Path(os.getenv("CRIME_DATA_DIR",   "data/crime_csvs"))
OUTPUT_DIR  = Path(os.getenv("CRIME_OUTPUT_DIR", "outputs"))
REPORT_DIR  = Path(OUTPUT_DIR / "reports")
ARCHIVE_DIR = Path(OUTPUT_DIR / "archive")
LOG_DIR     = Path("logs")

for d in [OUTPUT_DIR, REPORT_DIR, ARCHIVE_DIR, LOG_DIR]:
    d.mkdir(parents=True, exist_ok=True)

# ── ARGPARSE — COMMAND LINE ARGUMENTS ────────────────────────────────────────

parser = argparse.ArgumentParser(
    description="UK Police Crime Data Automation Pipeline",
    formatter_class=argparse.ArgumentDefaultsHelpFormatter
)
parser.add_argument("--data-dir",    type=str, default=str(DATA_DIR),
                    help="Path to folder containing crime CSV files")
parser.add_argument("--output-dir",  type=str, default=str(OUTPUT_DIR),
                    help="Path to output folder")
parser.add_argument("--forces",      type=str, nargs="+",
                    default=["metropolitan","west-midlands"],
                    help="Police forces to include")
parser.add_argument("--schedule",    action="store_true",
                    help="Run pipeline on a schedule rather than once")
parser.add_argument("--interval",    type=int, default=60,
                    help="Schedule interval in minutes (used with --schedule)")
parser.add_argument("--dry-run",     action="store_true",
                    help="Discover and validate files without processing")
parser.add_argument("--verbose",     action="store_true",
                    help="Enable debug-level logging")

args = parser.parse_args()

DATA_DIR   = Path(args.data_dir)
OUTPUT_DIR = Path(args.output_dir)

# ── LOGGING SETUP ─────────────────────────────────────────────────────────────

log_level = logging.DEBUG if args.verbose else logging.INFO
log_file  = LOG_DIR / f"pipeline_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"

logging.basicConfig(
    level=log_level,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[
        logging.FileHandler(log_file),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

# ── SUBPROCESS — SYSTEM COMMANDS ──────────────────────────────────────────────

def get_system_info():
    info = {}
    try:
        result = subprocess.run(
            ["python", "--version"],
            capture_output=True, text=True, timeout=5
        )
        info["python_version"] = result.stdout.strip() or result.stderr.strip()
    except Exception as e:
        info["python_version"] = f"Unknown ({e})"

    try:
        result = subprocess.run(
            ["pip", "show", "pandas"],
            capture_output=True, text=True, timeout=5
        )
        for line in result.stdout.splitlines():
            if line.startswith("Version"):
                info["pandas_version"] = line.split(": ")[1]
    except Exception as e:
        info["pandas_version"] = f"Unknown ({e})"

    try:
        result = subprocess.run(
            ["git", "rev-parse", "--short", "HEAD"],
            capture_output=True, text=True, timeout=5
        )
        info["git_commit"] = result.stdout.strip() if result.returncode == 0 else "not a git repo"
    except Exception:
        info["git_commit"] = "git not available"

    return info


def count_files_in_dir(directory: Path) -> dict:
    try:
        result = subprocess.run(
            ["find", str(directory), "-name", "*.csv", "-type", "f"],
            capture_output=True, text=True, timeout=10
        )
        files = [f for f in result.stdout.strip().split("\n") if f]
        return {"total_csvs": len(files), "directory": str(directory)}
    except Exception:
        # Windows fallback
        files = list(directory.glob("**/*.csv"))
        return {"total_csvs": len(files), "directory": str(directory)}


# ── FILE DISCOVERY & VALIDATION ───────────────────────────────────────────────

def discover_files(directory: Path, pattern: str = "**/*.csv") -> list[Path]:
    # glob pattern matching — recursive file discovery
    files = sorted(directory.glob(pattern))
    logger.info(f"Discovered {len(files)} CSV files in {directory}")
    return files


def discover_with_glob_module(directory: Path) -> list[str]:
    # glob module (alternative to pathlib)
    pattern = str(directory / "**" / "*.csv")
    files   = glob.glob(pattern, recursive=True)
    return sorted(files)


def validate_file(filepath: Path) -> bool:
    if not filepath.exists():
        logger.warning(f"File not found: {filepath}")
        return False
    if filepath.stat().st_size == 0:
        logger.warning(f"Empty file skipped: {filepath.name}")
        return False
    # Check file is readable
    try:
        with open(filepath, "r", encoding="utf-8", errors="ignore") as f:
            first_line = f.readline()
            if not first_line.strip():
                logger.warning(f"No header row: {filepath.name}")
                return False
    except Exception as e:
        logger.error(f"Cannot read {filepath.name}: {e}")
        return False
    return True


def extract_metadata_from_filename(filepath: Path) -> dict:
    name  = filepath.stem
    # regex to extract year, month, force from filename pattern YYYY-MM-force-street
    match = re.match(r"(\d{4})-(\d{2})-(.+)-street", name)
    if match:
        year, month, force = match.groups()
    else:
        parts = name.split("-")
        year  = parts[0] if len(parts) > 0 else "unknown"
        month = parts[1] if len(parts) > 1 else "unknown"
        force = "-".join(parts[2:-1]) if len(parts) > 3 else "unknown"
    return {
        "year"    : year,
        "month"   : month,
        "force"   : force,
        "filename": filepath.name,
        "size_kb" : round(filepath.stat().st_size / 1024, 1)
    }


# ── LOAD & CLEAN ──────────────────────────────────────────────────────────────

def load_csv_with_validation(filepath: Path) -> pd.DataFrame | None:
    try:
        df = pd.read_csv(filepath, dtype=str, low_memory=False)
        required_cols = ["Crime type", "Month"]
        missing = [c for c in required_cols if c not in df.columns]
        if missing:
            logger.error(f"Missing columns {missing} in {filepath.name}")
            return None
        logger.info(f"Loaded {filepath.name} — {len(df):,} rows")
        return df
    except Exception as e:
        logger.error(f"Failed to load {filepath.name}: {e}")
        return None


def clean_dataframe(df: pd.DataFrame, meta: dict) -> pd.DataFrame:
    df = df.copy()

    # Standardise column names
    df.columns = [c.strip().lower().replace(" ", "_") for c in df.columns]

    # Add source metadata from filename
    df["source_force"] = meta["force"]
    df["source_file"]  = meta["filename"]

    # Parse month to datetime
    df["month"] = pd.to_datetime(df["month"], format="%Y-%m", errors="coerce")

    # Convert coordinates to numeric
    df["longitude"] = pd.to_numeric(df.get("longitude", pd.Series(dtype=float)), errors="coerce")
    df["latitude"]  = pd.to_numeric(df.get("latitude",  pd.Series(dtype=float)), errors="coerce")

    # Standardise crime type casing
    if "crime_type" in df.columns:
        df["crime_type"] = df["crime_type"].str.strip().str.title()

    # Flag records with a crime ID (anti-social behaviour has no ID)
    if "crime_id" in df.columns:
        df["has_crime_id"] = df["crime_id"].notna()

    # Drop fully empty rows
    before = len(df)
    df     = df.dropna(how="all")
    if before - len(df) > 0:
        logger.debug(f"Dropped {before - len(df)} empty rows from {meta['filename']}")

    return df


def compute_file_stats(df: pd.DataFrame, meta: dict) -> dict:
    return {
        "source_file"   : meta["filename"],
        "force"         : meta["force"],
        "year"          : meta["year"],
        "month"         : meta["month"],
        "total_records" : len(df),
        "unique_crimes" : df["crime_type"].nunique() if "crime_type" in df.columns else 0,
        "missing_coords": int(df["longitude"].isna().sum()) if "longitude" in df.columns else 0,
        "size_kb"       : meta["size_kb"],
    }


# ── THREADING — BACKGROUND PROGRESS LOGGER ───────────────────────────────────

_stop_progress  = threading.Event()
_files_done     = {"count": 0}

def progress_logger(total_files: int, interval: int = 15):
    while not _stop_progress.is_set():
        done = _files_done["count"]
        pct  = round(done / total_files * 100, 1) if total_files > 0 else 0
        logger.info(f"Progress: {done}/{total_files} files ({pct}%)")
        _stop_progress.wait(timeout=interval)


# ── MAIN PIPELINE ─────────────────────────────────────────────────────────────

def run_pipeline():
    start_time = datetime.now()
    logger.info("=" * 60)
    logger.info("UK CRIME DATA PIPELINE STARTED")
    logger.info(f"Timestamp  : {start_time.strftime('%Y-%m-%d %H:%M:%S')}")
    logger.info(f"Data dir   : {DATA_DIR}")
    logger.info(f"Output dir : {OUTPUT_DIR}")
    logger.info(f"Forces     : {args.forces}")
    logger.info(f"Dry run    : {args.dry_run}")
    logger.info("=" * 60)

    # System info via subprocess
    sys_info = get_system_info()
    for k, v in sys_info.items():
        logger.info(f"System — {k}: {v}")

    dir_info = count_files_in_dir(DATA_DIR)
    logger.info(f"Files in data dir: {dir_info['total_csvs']}")

    # Discover files — both methods shown
    all_files      = discover_files(DATA_DIR)
    glob_files     = discover_with_glob_module(DATA_DIR)
    logger.info(f"pathlib.glob  : {len(all_files)} files")
    logger.info(f"glob.glob     : {len(glob_files)} files")

    if not all_files:
        logger.error("No CSV files found — exiting")
        return

    if args.dry_run:
        logger.info("Dry run — validating files only, not processing")
        for f in all_files:
            valid = validate_file(f)
            meta  = extract_metadata_from_filename(f)
            logger.info(f"  {'✓' if valid else '✗'} {f.name} ({meta['size_kb']} KB)")
        return

    # Start background progress thread
    _stop_progress.clear()
    progress_thread = threading.Thread(
        target=progress_logger,
        args=(len(all_files), 10),
        daemon=True
    )
    progress_thread.start()

    # Process each file
    all_frames = []
    file_stats = []
    errors     = []
    processed  = 0
    skipped    = 0

    for filepath in all_files:
        meta = extract_metadata_from_filename(filepath)

        # Filter by force if specified
        if args.forces and not any(f in meta["force"] for f in args.forces):
            logger.debug(f"Skipping {filepath.name} — force not in filter")
            skipped += 1
            continue

        if not validate_file(filepath):
            skipped += 1
            errors.append({"file": filepath.name, "reason": "invalid or empty"})
            continue

        df = load_csv_with_validation(filepath)
        if df is None:
            skipped += 1
            errors.append({"file": filepath.name, "reason": "load failed"})
            continue

        df_clean = clean_dataframe(df, meta)
        stats    = compute_file_stats(df_clean, meta)

        all_frames.append(df_clean)
        file_stats.append(stats)
        processed += 1
        _files_done["count"] = processed

    # Stop progress thread
    _stop_progress.set()

    logger.info(f"Processed : {processed} | Skipped: {skipped} | Errors: {len(errors)}")

    if not all_frames:
        logger.error("No data loaded — pipeline aborted")
        return

    # Combine all files into master dataset
    logger.info("Combining all files into master dataset...")
    master = pd.concat(all_frames, ignore_index=True)
    logger.info(f"Master dataset: {len(master):,} rows × {master.shape[1]} columns")

    # Aggregations
    logger.info("Running aggregations...")

    monthly_force = (
        master.groupby([master["month"].dt.to_period("M"), "source_force"])
        .size()
        .reset_index(name="total_crimes")
    )
    monthly_force["month"] = monthly_force["month"].astype(str)

    crime_breakdown = (
        master.groupby(["source_force", "crime_type"])
        .size()
        .reset_index(name="count")
        .sort_values(["source_force","count"], ascending=[True, False])
    )

    top5_by_force = (
        crime_breakdown.groupby("source_force")
        .head(5)
        .reset_index(drop=True)
    )

    master["year"] = master["month"].dt.year
    yoy = (
        master.groupby(["year","source_force"])
        .size()
        .reset_index(name="total_crimes")
    )

    # Export outputs
    logger.info("Exporting CSV outputs...")
    master.to_csv(OUTPUT_DIR / "master_crime_data.csv", index=False)
    monthly_force.to_csv(OUTPUT_DIR / "monthly_crime_by_force.csv", index=False)
    crime_breakdown.to_csv(OUTPUT_DIR / "crime_type_breakdown.csv", index=False)
    top5_by_force.to_csv(OUTPUT_DIR / "top5_crimes_by_force.csv", index=False)
    yoy.to_csv(OUTPUT_DIR / "year_on_year_comparison.csv", index=False)
    pd.DataFrame(file_stats).to_csv(OUTPUT_DIR / "file_processing_stats.csv", index=False)

    # Generate plain-text summary report
    report_path = REPORT_DIR / f"crime_summary_{datetime.now().strftime('%Y%m%d')}.txt"
    forces      = master["source_force"].unique().tolist()
    top_crime   = master["crime_type"].value_counts().idxmax() if "crime_type" in master.columns else "N/A"

    with open(report_path, "w") as f:
        f.write("=" * 60 + "\n")
        f.write("UK POLICE CRIME DATA — SUMMARY REPORT\n")
        f.write(f"Generated  : {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")
        f.write("=" * 60 + "\n\n")
        f.write(f"Files processed : {processed}\n")
        f.write(f"Total records   : {len(master):,}\n")
        f.write(f"Forces          : {', '.join(forces)}\n")
        f.write(f"Top crime type  : {top_crime}\n\n")

        f.write("RECORDS BY FORCE\n" + "-" * 40 + "\n")
        for force, count in master["source_force"].value_counts().items():
            f.write(f"{force:30s}: {count:>10,}\n")

        f.write("\nTOP 5 CRIME TYPES BY FORCE\n" + "-" * 40 + "\n")
        for force in forces:
            f.write(f"\n{force}:\n")
            subset = crime_breakdown[crime_breakdown["source_force"] == force].head(5)
            for _, row in subset.iterrows():
                f.write(f"  {row['crime_type']:40s}: {int(row['count']):>8,}\n")

        f.write("\nYEAR-ON-YEAR TOTALS\n" + "-" * 40 + "\n")
        for _, row in yoy.iterrows():
            f.write(f"  {int(row['year'])} | {row['source_force']:30s}: {int(row['total_crimes']):>10,}\n")

        if errors:
            f.write("\nFILES WITH ERRORS\n" + "-" * 40 + "\n")
            for e in errors:
                f.write(f"  {e['file']}: {e['reason']}\n")

    logger.info(f"Report saved: {report_path.name}")

    # Save run metadata as JSON
    duration = (datetime.now() - start_time).seconds
    run_meta = {
        "run_timestamp"   : start_time.isoformat(),
        "duration_seconds": duration,
        "files_processed" : processed,
        "files_skipped"   : skipped,
        "total_records"   : len(master),
        "forces"          : forces,
        "system_info"     : sys_info,
        "errors"          : errors,
        "outputs"         : [f.name for f in OUTPUT_DIR.glob("*.csv")]
    }
    with open(OUTPUT_DIR / "run_metadata.json", "w") as f:
        json.dump(run_meta, f, indent=2)

    # Archive processed input files
    archive_name = f"crime_data_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    shutil.make_archive(str(ARCHIVE_DIR / archive_name), "zip", DATA_DIR)
    logger.info(f"Archive created: {archive_name}.zip")

    # csv.writer — API-style run log
    csv_log_path = OUTPUT_DIR / "run_log.csv"
    log_exists   = csv_log_path.exists()
    with open(csv_log_path, "a", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        if not log_exists:
            writer.writerow(["timestamp","files_processed","total_records","duration_s","errors"])
        writer.writerow([
            start_time.isoformat(), processed, len(master), duration, len(errors)
        ])

    # csv.DictWriter — per-force summary
    with open(OUTPUT_DIR / "force_summary.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=["force","total_records","top_crime"])
        writer.writeheader()
        for force in forces:
            subset    = master[master["source_force"] == force]
            top       = subset["crime_type"].value_counts().idxmax() if "crime_type" in subset.columns else "N/A"
            writer.writerow({"force": force, "total_records": len(subset), "top_crime": top})

    # csv.reader — read back run log to verify
    with open(csv_log_path, "r", encoding="utf-8") as f:
        reader = csv.reader(f)
        logger.info("Run log entries:")
        for row in reader:
            logger.info(f"  {row}")

    # os.path operations
    logger.info(f"\nos.path.exists(output_dir)  : {os.path.exists(OUTPUT_DIR)}")
    logger.info(f"os.path.getsize(master.csv) : {os.path.getsize(OUTPUT_DIR / 'master_crime_data.csv'):,} bytes")
    logger.info(f"os.path.abspath             : {os.path.abspath(OUTPUT_DIR)}")
    logger.info(f"os.getcwd()                 : {os.getcwd()}")
    logger.info(f"os.listdir(output)          : {os.listdir(OUTPUT_DIR)[:5]}")

    # shutil — copy a report as backup
    backup_path = OUTPUT_DIR / f"report_backup_{datetime.now().strftime('%Y%m%d')}.txt"
    shutil.copy(report_path, backup_path)
    logger.info(f"shutil.copy — backup created: {backup_path.name}")

    logger.info("=" * 60)
    logger.info("PIPELINE COMPLETE")
    logger.info(f"Duration      : {duration}s")
    logger.info(f"Processed     : {processed} files")
    logger.info(f"Total records : {len(master):,}")
    logger.info(f"Outputs in    : {OUTPUT_DIR}/")
    logger.info(f"Log saved to  : {log_file}")
    logger.info("=" * 60)

    return run_meta


# ── SCHEDULE — AUTOMATED RECURRING RUNS ──────────────────────────────────────

def scheduled_run():
    logger.info(f"Scheduled run triggered at {datetime.now().strftime('%H:%M:%S')}")
    run_pipeline()


if __name__ == "__main__":
    if args.schedule:
        logger.info(f"Scheduling pipeline every {args.interval} minutes")
        schedule.every(args.interval).minutes.do(scheduled_run)

        # Run immediately then on schedule
        scheduled_run()
        while True:
            schedule.run_pending()
            time.sleep(30)
    else:
        run_pipeline()
