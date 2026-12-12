# Member 3 - Data Cleaning Methodology

Project: Airline Flight Delays and Operational Performance (BTS 2025: January, April, July, November)

This document describes the cleaning *design*. It contains no execution results; for results see
`Member_3_Data_Quality_Report.md` and `Member_3_Execution_Summary.md`.

## 1. Principles

1. Columns are discovered from the real CSV headers. No column name is assumed to exist; roles such as
   "arrival delay" are resolved from a priority alias list and rules that need a missing column are skipped and reported.
2. Everything is read as text first, so no value is silently altered by schema inference.
3. Only two kinds of rows are ever removed from the clean dataset: **exact duplicates** and **genuinely invalid records**.
   Removed invalid and malformed rows are written to quarantine Parquet files rather than discarded.
4. Cancelled flights, diverted flights, negative delays and extreme delays are legitimate and are preserved.
5. Sample and full mode use the identical code path; only the row selection at read time differs.

## 2. Processing steps

1. **Validate and extract ZIPs** - checks all four expected files exist, are valid ZIP archives (CRC test) and contain a CSV.
2. **Read** - each CSV is read with a schema derived from its own header (all columns as strings) plus a corrupt-record column.
3. **Standardise schemas** - header names are trimmed and sanitised for Parquet. Columns that differ only by case/spacing or that fill the
   same role under a different BTS naming (for example `FL_DATE` vs `FlightDate`) are mapped to one canonical name. Columns missing
   from a month are padded with nulls and reported. Columns empty in every month (e.g. the BTS trailing-comma column) are dropped.
4. **Source month** - `source_month` (YYYY-MM) and `source_file` are added to every record.
5. **Malformed rows** - rows with the wrong number of fields are quarantined.
6. **Global exact-duplicate removal** - after combining all months, rows identical in *every* source column are collapsed to one copy.
   `source_month`/`source_file` are metadata and are not part of the comparison. `duplicate_group_size` records how many identical copies existed.
   Near-duplicates (same flight key, different values) are never removed.
7. **Typing** - strings trimmed, empty strings become null, numeric/date columns are cast. Values that fail to cast become null and are counted per column.
8. **Missing-value profile** - nulls are profiled against field applicability (table below). No imputation is performed.
9. **Invalid / suspicious detection** - hard rules move records to quarantine; suspicious rules only flag.
10. **Outlier analysis** - quantiles, IQR fences and fixed thresholds for departure and arrival delay. Rows beyond 3 x IQR are flagged only.
11. **Derived features** - see section 5.
12. **Row-count tracking** - every step is recorded in the cleaning log with rows before/after and the decision taken.
13. **Parquet output and validation** - the Parquet is re-read and validated independently of the in-memory result.

## 3. Missing-value applicability

A null is *expected* when the field cannot exist for that flight type. These nulls are left as null.

| Field group | Value expected when | Roles |
|---|---|---|
| departure_fields | not cancelled | dep_time, dep_delay, dep_delay_minutes, dep_del15, taxi_out, wheels_off |
| arrival_fields | not cancelled and not diverted | arr_time, arr_delay, arr_delay_minutes, arr_del15, taxi_in, wheels_on, actual_elapsed, air_time |
| delay_cause_fields | completed flight with ArrDelay >= 15 | carrier_delay, weather_delay, nas_delay, security_delay, late_aircraft_delay |
| cancellation_code | cancelled | cancellation_code |
| core_required_fields | always | flight_date, carrier, flight_number, origin, dest, cancelled, diverted, crs_dep_time, crs_arr_time, crs_elapsed, distance |

## 4. Invalid-record rules

**Hard rules - record quarantined (genuinely impossible or unusable):**

| Rule | Description |
|---|---|
| missing_or_unparseable_flight_date | Flight date is null or could not be parsed |
| missing_origin_or_destination | Origin or destination airport is missing |
| missing_carrier | Reporting carrier is missing |
| missing_flight_number | Flight number is missing |
| invalid_cancelled_flag | Cancelled flag is null or not 0/1 |
| invalid_diverted_flag | Diverted flag is null or not 0/1 |
| impossible_clock_time | A HHMM clock field is outside 0000-2400 or has minutes > 59 |
| negative_duration_or_distance | Taxi/air/elapsed time or distance is negative (physically impossible; negative DELAYS are valid) |

**Suspicious rules - record kept, listed in `dq_suspicious_reasons`:**

| Rule | Description |
|---|---|
| cancelled_and_diverted_both | Record is flagged both cancelled and diverted |
| origin_equals_destination | Origin equals destination |
| flight_date_outside_source_month | Flight date falls outside the month of its source file |
| flight_date_components_mismatch | Year/Month/DayofMonth columns disagree with the flight date |
| dep_delay_minutes_inconsistent | DepDelayMinutes != max(DepDelay, 0) |
| dep_del15_inconsistent | DepDel15 flag disagrees with DepDelay >= 15 |
| arr_delay_minutes_inconsistent | ArrDelayMinutes != max(ArrDelay, 0) |
| arr_del15_inconsistent | ArrDel15 flag disagrees with ArrDelay >= 15 |
| cancelled_with_operational_data | Cancelled flight carries departure/arrival/air-time values |
| completed_missing_arrival_data | Completed flight lacks arrival time or arrival delay |
| completed_missing_departure_data | Non-cancelled flight lacks departure time or departure delay |
| cancelled_missing_cancellation_code | Cancelled flight without a cancellation code |
| cancellation_code_on_non_cancelled | Cancellation code present on a non-cancelled flight |
| actual_elapsed_less_than_air_time | ActualElapsedTime is smaller than AirTime |
| zero_distance | Distance equals zero |
| cause_delay_sum_mismatch | Sum of delay-cause minutes differs from ArrDelay by more than 1 |
| missing_scheduled_time | Scheduled departure or arrival time is missing |

Negative `DepDelay`/`ArrDelay` are valid (early departure/arrival) and never trigger a rule.

## 5. Derived features

| Column | Definition |
|---|---|
| `flight_status` | Cancelled / Diverted / Completed |
| `flight_year`, `flight_month`, `flight_day_of_month`, `flight_day_of_week` (1=Mon), `is_weekend`, `season` | From the flight date |
| `route` | Origin-Destination |
| `crs_dep_hour`, `dep_hour`, `crs_arr_hour`, `dep_time_of_day` | Hour from HHMM; Night 0-5, Morning 6-11, Afternoon 12-17, Evening 18-23 |
| `distance_band` | Short (<500 mi), Medium (500-1499), Long (>=1500) |
| `is_dep_delayed_15`, `is_arr_delayed_15` | Delay >= 15 min; null when the delay is not applicable |
| `dep_delay_category`, `arr_delay_category` | Cancelled | Diverted | Unknown (no arrival delay) | Early (<0) | On Time (0-14) | Minor Delay (15-59) | Moderate Delay (60-179) | Severe Delay (>=180) |
| `delay_change_in_flight` | ArrDelay - DepDelay |
| `taxi_total_minutes` | TaxiOut + TaxiIn |
| `total_cause_delay_minutes`, `primary_delay_cause` | Sum and largest of the five BTS cause-delay fields |
| `dep_delay_outlier`, `arr_delay_outlier` | Outside the 3 x IQR fences (flag only) |
| `dq_suspicious_reasons`, `dq_suspicious_flag_count` | Suspicious rules that fired |
| `record_hash`, `duplicate_group_size` | SHA-256 of all raw source values; copies collapsed |

## 6. Sample mode

Approximately 10,000 rows per month are drawn with a seeded random sample (reproducible), then pushed through the full pipeline including
Parquet writing and validation. Sample outputs go to `*_sample.parquet` and are labelled SAMPLE everywhere. Duplicate counts from a
sample are not representative of the full data.

## 7. Known limits

- Exact duplicates are detected on the raw text values. Rows that differ only by formatting (e.g. `1.0` vs `1.00`) are different records by definition.
- Suspicious-rule thresholds (such as the 1-minute tolerance on cause-delay sums) are documented design choices, not BTS definitions.
