# BigData_Airline_Project - Member 3: Data Cleaning & Preprocessing

PySpark pipeline for **Airline Flight Delays and Operational Performance** using four BTS months of 2025
(January, April, July, November).

## Status: completed and verified
Both execution modes have been run successfully on the project machine (Windows 11, Python 3.10.11, JDK 17, PySpark 3.5.5, 16 GB RAM).
The statistics are stored in `reports/stats/member3_full_stats.json` and `reports/stats/member3_sample_stats.json`, which are the source of truth;
the reports in `reports/` are generated from them.

| Result | Sample (smoke test, ~10,000 rows/month) | Full (all records) |
|---|---|---|
| Rows read from CSV | see `member3_sample_stats.json` | 2,325,675 |
| Malformed records | see JSON | 0 |
| Exact duplicates removed | see JSON | 0 |
| Hard-invalid records quarantined | see JSON | 4 |
| Final clean rows | 40,000 | 2,325,671 |
| Validation checks passed | 14 / 14 | 14 / 14 |
| Elapsed time | see JSON | 110.29 s |

Full-mode reconciliation: 2,325,675 read - 0 malformed - 0 duplicates - 4 hard-invalid = 2,325,671 final rows.
Sample figures are a smoke test of the same code and are not final results.

## Quick start (Windows)
* **Review results (no re-run):** open the reports in `reports\`, or open the notebook and Run All - it only displays the saved statistics.
* **Re-run (optional, overwrites that mode's outputs):** `run_selftest.bat`, `run_sample.bat`, `run_full.bat`, or `run_all.bat`
  (self-test -> sample -> full; stops on the first failure with a non-zero exit code).

Details: `WINDOWS_INSTRUCTIONS.md`.

## What the pipeline does
Validates/extracts ZIPs -> reads CSVs as text -> inspects and standardises schemas (columns discovered dynamically) -> keeps `source_month`
-> quarantines malformed rows -> removes **only exact duplicates**, globally across all months and all source columns -> types the data
-> profiles missing values by flight-field applicability (no imputation) -> quarantines only genuinely invalid records and flags suspicious ones
-> preserves cancelled/diverted flights and negative delays -> analyses outliers without deleting them -> derives features
(incl. `arr_delay_category`) -> logs row counts and decisions -> writes Parquet -> re-reads and validates it.
Sample and full mode share exactly the same code; only the row selection at read time differs.

## Files
| Path | Purpose |
|---|---|
| `scripts/member3_pipeline.py` | The pipeline (all cleaning logic) |
| `scripts/run_member3.py` | Command-line runner (`--mode sample|full|both`) |
| `scripts/member3_selftest.py` | Self-test with small synthetic data only (writes to a temp folder) |
| `scripts/build_member3_notebook.py` | Generates the notebook |
| `scripts/generate_member3_reports.py` | Builds the reports from the statistics JSON files |
| `notebooks/Member_3_Data_Cleaning_Preprocessing.ipynb` | Explains the stages and displays the saved statistics; no stored outputs; does not run the pipeline unless a flag is switched on |
| `reports/Member_3_*.md` | Methodology, Data Quality Report, Execution Summary |
| `reports/stats/` | JSON statistics written by the real runs |
| `data/processed/` | Parquet outputs (clean + quarantine) |
| `logs/` | Run logs |
| `run_*.bat` | Windows launchers |

## Key output columns
Original BTS columns (typed), `source_month`, `source_file`, `record_hash`, `duplicate_group_size`, plus derived columns listed in
`reports/Member_3_Cleaning_Methodology.md` (e.g. `flight_status`, `arr_delay_category`, `is_arr_delayed_15`, `route`, `season`,
`dep_time_of_day`, `distance_band`, `primary_delay_cause`, `arr_delay_outlier`, `dq_suspicious_reasons`).
