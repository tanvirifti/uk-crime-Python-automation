# UK Police Crime Data — Automated Processing Pipeline

## Overview
A production-style automation pipeline that processes UK street-level crime data from multiple police forces. The pipeline discovers, validates, cleans, and aggregates 48 monthly CSV files into a unified dataset — with full logging, error handling, parallel processing, scheduled runs, and automatic archiving.

**Data Source:** [data.police.uk — Custom Download](https://data.police.uk/data/)
**Forces:** Metropolitan Police Service, West Midlands Police
**Period:** April 2024 — March 2026

## Problem Statement
Each month, UK police forces publish individual CSV files. Manually downloading, cleaning, combining, and reporting on these files is repetitive and error-prone. This pipeline automates the entire workflow — from file discovery to archiving — and can be re-run each month with a single command, or left to run automatically on a schedule.

## Project Structure
```
uk-crime-Python-automation/
│
├── data/
│   └── crime_csvs/          ← 48 monthly CSV files
│
├── logs/                    ← timestamped log file per run
│
├── outputs/
│   ├── master_crime_data.csv
│   ├── monthly_crime_by_force.csv
│   ├── crime_type_breakdown.csv
│   ├── top5_crimes_by_force.csv
│   ├── year_on_year_comparison.csv
│   ├── file_processing_stats.csv
│   ├── force_summary.csv
│   ├── run_log.csv
│   ├── run_metadata.json
│   ├── reports/
│   │   └── crime_summary_YYYYMMDD.txt
│   └── archive/
│       └── crime_data_YYYYMMDD.zip
│
├── .env                     ← optional config (not committed)
├── uk_crime_pipeline.py
├── requirements.txt
└── README.md
```

## How to Run

**Basic run:**
```bash
pip install -r requirements.txt
python uk_crime_pipeline.py
```

**With options:**
```bash
# Validate files without processing
python uk_crime_pipeline.py --dry-run

# Filter to one force only
python uk_crime_pipeline.py --forces metropolitan

# Enable debug logging
python uk_crime_pipeline.py --verbose

# Run on a schedule every 60 minutes
python uk_crime_pipeline.py --schedule --interval 60

# Custom data and output directories
python uk_crime_pipeline.py --data-dir /path/to/csvs --output-dir /path/to/outputs
```

**Environment variables (.env file):**
```
CRIME_DATA_DIR=data/crime_csvs
CRIME_OUTPUT_DIR=outputs
```

> **Note:** `master_crime_data.csv` is excluded from Git via `.gitignore` as it exceeds GitHub's 100MB file size limit. It is regenerated automatically on each run.

## What the Pipeline Does

1. **Discovers** all CSV files using both `pathlib.glob` and the `glob` module
2. **Validates** each file — checks existence, size, encoding, and required columns
3. **Extracts metadata** from filename using `re` regex — year, month, force
4. **Cleans** each file — standardises column names, parses dates, converts coordinates, flags records
5. **Logs** every step to a timestamped file in `logs/` using the `logging` module
6. **Reports progress** via a background `threading` thread every 10 seconds
7. **Combines** all 48 files into one master dataset using `pd.concat`
8. **Aggregates** — monthly totals by force, crime type breakdown, year-on-year comparison, top 5 crimes per force
9. **Exports** 6 CSV outputs plus a plain-text summary report
10. **Saves** run metadata as JSON — duration, records, system info, errors
11. **Archives** raw input files as a ZIP using `shutil.make_archive`
12. **Logs** each run to a cumulative `run_log.csv` using the `csv` module
13. **Schedules** recurring runs using the `schedule` library (optional)

## Key Results

- **48 CSV files** processed in a single run (~53 seconds)
- **2,927,864 total crime records** — Metropolitan Police and West Midlands combined
- Metropolitan Police: 2,270,097 records
- West Midlands Police: 657,767 records
- Zero errors across all 48 files
- Most common crime type: **Violence and Sexual Offences**

**Year-on-year:**
Crime volumes increased in 2025 compared to 2024 across both forces.

**Top crimes — Metropolitan Police:**
Violence and Sexual Offences, Anti-Social Behaviour, Other Theft, Theft from the Person, Vehicle Crime

**Top crimes — West Midlands:**
Violence and Sexual Offences, Shoplifting, Vehicle Crime, Criminal Damage and Arson, Anti-Social Behaviour

## Automation Concepts Covered

**File System:**
`pathlib.Path`, `pathlib.glob()`, `glob.glob()`, `os.path.exists()`, `os.path.getsize()`, `os.path.abspath()`, `os.getcwd()`, `os.listdir()`, `os.makedirs()`

**Logging:**
`logging.basicConfig()`, `FileHandler`, `StreamHandler`, dual output (file + console), timestamped log files, `DEBUG` and `INFO` levels

**Subprocess:**
`subprocess.run()` — Python version check, pip package info, git commit hash

**Threading:**
`threading.Thread`, `threading.Event`, background progress reporter, daemon thread

**Scheduling:**
`schedule.every().minutes.do()` — recurring automated runs with `time.sleep()`

**Environment Variables:**
`python-dotenv`, `load_dotenv()`, `os.getenv()` with fallback defaults

**CLI Arguments:**
`argparse.ArgumentParser` — `--data-dir`, `--output-dir`, `--forces`, `--schedule`, `--interval`, `--dry-run`, `--verbose`

**Regex:**
`re.match()` — extract year, month, force from filenames

**Archive:**
`shutil.make_archive()` — ZIP archive of processed files, `shutil.copy()` — report backup

**CSV Module:**
`csv.writer`, `csv.reader`, `csv.DictWriter` — run logging and force summary

**JSON:**
`json.dump()` — structured run metadata with system info

**Data Processing:**
`pd.concat()` — combining 48 DataFrames, multiple `.groupby().agg()` outputs, `.to_csv()` exports

**Error Handling:**
Per-file try/except, graceful skip on failure, error tracking in metadata

## Author
**Tanvir Ahmed Ifti**
BSc (Hons) Data Science & Artificial Intelligence
University of East London
