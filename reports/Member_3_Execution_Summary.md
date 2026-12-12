# Member 3 - Execution Summary

Generated: 2026-12-11 22:31:14 (local time)

Status values: `PENDING` means the pipeline has not been run; any other status reflects a genuine local execution.

| Mode | Status | Finished (UTC) | Elapsed (s) | Final rows | Validation |
|---|---|---|---|---|---|
| SAMPLE | completed | 2026-12-11T20:13:14+00:00 | 48.38 | 40,000 | ALL PASSED |
| FULL | completed | 2026-12-11T20:31:14+00:00 | 110.29 | 2,325,671 | ALL PASSED |

## SAMPLE run

**SAMPLE RESULTS (~10000 rows per month, smoke test only - NOT final)**

| Environment | Value |
|---|---|
| Python | 3.10.11 |
| PySpark | 3.5.5 |
| Java | 17.0.21.1 |
| Platform | Windows-10-10.0.26300-SP0 |
| Driver memory | 6g |
| Shuffle partitions | 48 |
| Cores | 16 |

| Stage | Seconds |
|---|---|
| 01_validate_and_extract_zips | 4.86 |
| 02_read_and_standardize_schema | 10.77 |
| 03_global_exact_duplicate_removal | 2.05 |
| 04_type_casting_and_normalisation | 5.65 |
| 05_missing_value_profile | 1.43 |
| 06_invalid_and_suspicious_detection | 2.06 |
| 07_outlier_analysis_and_derived_features | 7.02 |
| 08_write_parquet | 2.23 |
| 09_validate_output | 1.38 |

| Output | Path |
|---|---|
| clean_parquet | `C:\Users\eng Mohamed\Downloads\BigData_Airline_Project\BigData_Airline_Project\data\processed\flights_clean_sample.parquet` |
| log_file | `C:\Users\eng Mohamed\Downloads\BigData_Airline_Project\BigData_Airline_Project\logs\member3_sample_20261211_221225.log` |
| stats_json | `C:\Users\eng Mohamed\Downloads\BigData_Airline_Project\BigData_Airline_Project\reports\stats\member3_sample_stats.json` |

Cleaning decisions (row counts per step):

| Step | Decision | Rows before | Rows after |
|---|---|---|---|
| extract | Validated ZIP integrity and extracted CSV members | n/a | n/a |
| read | Read all CSV files as strings with explicit header-derived schema; kept source_month/source_file | n/a | 40,000 |
| sample | SAMPLE MODE: seeded random sample of up to 10000 rows per month | n/a | n/a |
| malformed | Structurally malformed CSV records quarantined (not silently dropped) | 40,000 | 40,000 |
| schema | Dropped columns that are 100% empty in every month (e.g. BTS trailing-comma column) | n/a | n/a |
| exact_duplicates | Removed only exact duplicates across ALL source columns, globally across the four months (one copy kept; earliest source_month retained) | 40,000 | 40,000 |
| typing | Trimmed strings, empty strings -> null, cast numeric/date columns. Unparseable values become null and are counted (never silently dropped) | 40,000 | 40,000 |
| missing_values | Profiled missing values by flight-field applicability. NO imputation: nulls on cancelled/diverted/non-delayed flights are structurally expected and left as null | n/a | n/a |
| invalid_records | Only genuinely invalid records (hard rules) moved to quarantine Parquet; merely suspicious records are KEPT and flagged in dq_suspicious_reasons | 40,000 | 40,000 |
| preserve_status | Cancelled and diverted flights preserved; negative delays accepted as valid early departures/arrivals | n/a | n/a |
| outliers | Analysed delay outliers (quantiles, IQR fences, thresholds); flagged but did not delete | n/a | n/a |
| derived_features | Created derived features incl. arr_delay_category / is_arr_delayed_15 (Cancelled \| Diverted \| Unknown (no arrival delay) \| Early (<0) \| On Time (0-14) \| Minor Delay (15-59) \| Moderate Delay (60-179) \| Severe Delay (>=180)) | n/a | n/a |
| write | Wrote cleaned dataset to Parquet | 40,000 | 40,000 |
| validate | Re-read Parquet and ran final validation checks | n/a | n/a |

## FULL run

**FULL RESULTS (all records of the four original datasets)**

| Environment | Value |
|---|---|
| Python | 3.10.11 |
| PySpark | 3.5.5 |
| Java | 17.0.21.1 |
| Platform | Windows-10-10.0.26300-SP0 |
| Driver memory | 6g |
| Shuffle partitions | 48 |
| Cores | 16 |

| Stage | Seconds |
|---|---|
| 01_validate_and_extract_zips | 2.25 |
| 02_read_and_standardize_schema | 15.79 |
| 03_global_exact_duplicate_removal | 17.26 |
| 04_type_casting_and_normalisation | 26.95 |
| 05_missing_value_profile | 2.75 |
| 06_invalid_and_suspicious_detection | 12.37 |
| 07_outlier_analysis_and_derived_features | 6.66 |
| 08_write_parquet | 9.92 |
| 09_validate_output | 4.49 |

| Output | Path |
|---|---|
| clean_parquet | `C:\Users\eng Mohamed\Downloads\BigData_Airline_Project\BigData_Airline_Project\data\processed\flights_clean_full.parquet` |
| invalid_quarantine_parquet | `C:\Users\eng Mohamed\Downloads\BigData_Airline_Project\BigData_Airline_Project\data\processed\flights_quarantine_invalid_full.parquet` |
| log_file | `C:\Users\eng Mohamed\Downloads\BigData_Airline_Project\BigData_Airline_Project\logs\member3_full_20261211_222924.log` |
| stats_json | `C:\Users\eng Mohamed\Downloads\BigData_Airline_Project\BigData_Airline_Project\reports\stats\member3_full_stats.json` |

Cleaning decisions (row counts per step):

| Step | Decision | Rows before | Rows after |
|---|---|---|---|
| extract | Validated ZIP integrity and extracted CSV members | n/a | n/a |
| read | Read all CSV files as strings with explicit header-derived schema; kept source_month/source_file | n/a | 2,325,675 |
| malformed | Structurally malformed CSV records quarantined (not silently dropped) | 2,325,675 | 2,325,675 |
| schema | Dropped columns that are 100% empty in every month (e.g. BTS trailing-comma column) | n/a | n/a |
| exact_duplicates | Removed only exact duplicates across ALL source columns, globally across the four months (one copy kept; earliest source_month retained) | 2,325,675 | 2,325,675 |
| typing | Trimmed strings, empty strings -> null, cast numeric/date columns. Unparseable values become null and are counted (never silently dropped) | 2,325,675 | 2,325,675 |
| missing_values | Profiled missing values by flight-field applicability. NO imputation: nulls on cancelled/diverted/non-delayed flights are structurally expected and left as null | n/a | n/a |
| invalid_records | Only genuinely invalid records (hard rules) moved to quarantine Parquet; merely suspicious records are KEPT and flagged in dq_suspicious_reasons | 2,325,675 | 2,325,671 |
| preserve_status | Cancelled and diverted flights preserved; negative delays accepted as valid early departures/arrivals | n/a | n/a |
| outliers | Analysed delay outliers (quantiles, IQR fences, thresholds); flagged but did not delete | n/a | n/a |
| derived_features | Created derived features incl. arr_delay_category / is_arr_delayed_15 (Cancelled \| Diverted \| Unknown (no arrival delay) \| Early (<0) \| On Time (0-14) \| Minor Delay (15-59) \| Moderate Delay (60-179) \| Severe Delay (>=180)) | n/a | n/a |
| write | Wrote cleaned dataset to Parquet | 2,325,671 | 2,325,671 |
| validate | Re-read Parquet and ran final validation checks | n/a | n/a |

## How to run

```
python scripts\run_member3.py --mode sample
python scripts\run_member3.py --mode full
```
