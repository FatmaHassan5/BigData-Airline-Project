# Member 3 - Data Quality Report

Generated: 2026-12-11 22:31:14 (local time). All numbers below come from actual local Spark execution recorded in `reports/stats/`. Nothing is estimated.

## A. FULL RESULTS (final)

> **FULL RESULTS (all records of the four original datasets)**  
> Status: `completed` | started 2026-12-11T20:29:24+00:00 | finished 2026-12-11T20:31:14+00:00 | elapsed 110.29 s

### 1. Row counts and reconciliation

| Step | Rows |
|---|---|
| Rows read from CSV files | 2,325,675 |
| Malformed CSV records quarantined | 0 |
| Exact duplicates removed (global, all source columns) | 0 |
| Genuinely invalid records quarantined | 4 |
| **Final clean rows** | 2,325,671 |
| Reconciliation balanced | True |

| Source month | Rows read | Final rows |
|---|---|---|
| 2025-01 | 539,747 | 539,747 |
| 2025-04 | 583,950 | 583,950 |
| 2025-07 | 631,428 | 631,428 |
| 2025-11 | 570,550 | 570,546 |

### 2. Schema inspection and standardisation

- Source columns kept: **85** (85 present in all four months)
- Columns dropped because they were empty in every month: Div3Airport, Div3AirportID, Div3AirportSeqID, Div3WheelsOn, Div3TotalGTime, Div3LongestGTime, Div3WheelsOff, Div3TailNum, Div4Airport, Div4AirportID, Div4AirportSeqID, Div4WheelsOn, Div4TotalGTime, Div4LongestGTime, Div4WheelsOff, Div4TailNum, Div5Airport, Div5AirportID, Div5AirportSeqID, Div5WheelsOn, Div5TotalGTime, Div5LongestGTime, Div5WheelsOff, Div5TailNum, _empty_col_109
- Columns present in only some months: 0
- Columns renamed to a canonical name: 0
- Unresolved column roles (analysis steps depending on them were skipped): none

Resolved roles: `actual_elapsed`=`ActualElapsedTime`, `air_time`=`AirTime`, `arr_del15`=`ArrDel15`, `arr_delay`=`ArrDelay`, `arr_delay_minutes`=`ArrDelayMinutes`, `arr_time`=`ArrTime`, `cancellation_code`=`CancellationCode`, `cancelled`=`Cancelled`, `carrier`=`Reporting_Airline`, `carrier_delay`=`CarrierDelay`, `crs_arr_time`=`CRSArrTime`, `crs_dep_time`=`CRSDepTime`, `crs_elapsed`=`CRSElapsedTime`, `day_of_month`=`DayofMonth`, `day_of_week`=`DayOfWeek`, `dep_del15`=`DepDel15`, `dep_delay`=`DepDelay`, `dep_delay_minutes`=`DepDelayMinutes`, `dep_time`=`DepTime`, `dest`=`Dest`, `distance`=`Distance`, `diverted`=`Diverted`, `flight_date`=`FlightDate`, `flight_number`=`Flight_Number_Reporting_Airline`, `flights`=`Flights`, `late_aircraft_delay`=`LateAircraftDelay`, `month`=`Month`, `nas_delay`=`NASDelay`, `origin`=`Origin`, `security_delay`=`SecurityDelay`, `tail_number`=`Tail_Number`, `taxi_in`=`TaxiIn`, `taxi_out`=`TaxiOut`, `weather_delay`=`WeatherDelay`, `wheels_off`=`WheelsOff`, `wheels_on`=`WheelsOn`, `year`=`Year`

### 3. Exact duplicates

Scope: global across all four months, all source columns compared exactly.

| Metric | Value |
|---|---|
| Rows before | 2,325,675 |
| Rows after | 2,325,675 |
| Rows removed | 0 |
| Duplicate groups | 0 |
| Largest group size | 1 |

No type-casting failures were detected.

### 4. Missing values by field applicability

Basis: after malformed-row quarantine and exact-duplicate removal, before invalid-record handling.

| Group | Applies when | Column | Applicable rows | Missing when applicable | Missing % (applicable) | Expected missing (not applicable) | Present although not applicable |
|---|---|---|---|---|---|---|---|
| departure_fields | not cancelled | DepTime | 2,274,781 | 0 | 0.00 | 48,922 | 1,972 |
| departure_fields | not cancelled | DepDelay | 2,274,781 | 0 | 0.00 | 49,076 | 1,818 |
| departure_fields | not cancelled | DepDelayMinutes | 2,274,781 | 0 | 0.00 | 49,076 | 1,818 |
| departure_fields | not cancelled | DepDel15 | 2,274,781 | 0 | 0.00 | 49,076 | 1,818 |
| departure_fields | not cancelled | TaxiOut | 2,274,781 | 0 | 0.00 | 50,636 | 258 |
| departure_fields | not cancelled | WheelsOff | 2,274,781 | 0 | 0.00 | 50,636 | 258 |
| arrival_fields | not cancelled and not diverted | ArrTime | 2,268,106 | 0 | 0.00 | 51,572 | 5,997 |
| arrival_fields | not cancelled and not diverted | ArrDelay | 2,268,106 | 0 | 0.00 | 57,569 | 0 |
| arrival_fields | not cancelled and not diverted | ArrDelayMinutes | 2,268,106 | 0 | 0.00 | 57,569 | 0 |
| arrival_fields | not cancelled and not diverted | ArrDel15 | 2,268,106 | 0 | 0.00 | 57,569 | 0 |
| arrival_fields | not cancelled and not diverted | TaxiIn | 2,268,106 | 0 | 0.00 | 51,572 | 5,997 |
| arrival_fields | not cancelled and not diverted | WheelsOn | 2,268,106 | 0 | 0.00 | 51,572 | 5,997 |
| arrival_fields | not cancelled and not diverted | ActualElapsedTime | 2,268,106 | 0 | 0.00 | 57,569 | 0 |
| arrival_fields | not cancelled and not diverted | AirTime | 2,268,106 | 0 | 0.00 | 57,569 | 0 |
| delay_cause_fields | completed flight with ArrDelay >= 15 | CarrierDelay | 502,916 | 0 | 0.00 | 1,822,759 | 0 |
| delay_cause_fields | completed flight with ArrDelay >= 15 | WeatherDelay | 502,916 | 0 | 0.00 | 1,822,759 | 0 |
| delay_cause_fields | completed flight with ArrDelay >= 15 | NASDelay | 502,916 | 0 | 0.00 | 1,822,759 | 0 |
| delay_cause_fields | completed flight with ArrDelay >= 15 | SecurityDelay | 502,916 | 0 | 0.00 | 1,822,759 | 0 |
| delay_cause_fields | completed flight with ArrDelay >= 15 | LateAircraftDelay | 502,916 | 0 | 0.00 | 1,822,759 | 0 |
| cancellation_code | cancelled | CancellationCode | 50,894 | 0 | 0.00 | 2,274,781 | 0 |
| core_required_fields | always | FlightDate | 2,325,675 | 0 | 0.00 | 0 | 0 |
| core_required_fields | always | Reporting_Airline | 2,325,675 | 0 | 0.00 | 0 | 0 |
| core_required_fields | always | Flight_Number_Reporting_Airline | 2,325,675 | 0 | 0.00 | 0 | 0 |
| core_required_fields | always | Origin | 2,325,675 | 0 | 0.00 | 0 | 0 |
| core_required_fields | always | Dest | 2,325,675 | 0 | 0.00 | 0 | 0 |
| core_required_fields | always | Cancelled | 2,325,675 | 0 | 0.00 | 0 | 0 |
| core_required_fields | always | Diverted | 2,325,675 | 0 | 0.00 | 0 | 0 |
| core_required_fields | always | CRSDepTime | 2,325,675 | 0 | 0.00 | 0 | 0 |
| core_required_fields | always | CRSArrTime | 2,325,675 | 0 | 0.00 | 0 | 0 |
| core_required_fields | always | CRSElapsedTime | 2,325,675 | 0 | 0.00 | 0 | 0 |
| core_required_fields | always | Distance | 2,325,675 | 0 | 0.00 | 0 | 0 |

Columns with the most missing values overall:

| Column | Null count | Null % |
|---|---|---|
| Div2WheelsOff | 2,325,640 | 100.00 |
| Div2TailNum | 2,325,640 | 100.00 |
| Div2Airport | 2,325,607 | 100.00 |
| Div2AirportID | 2,325,607 | 100.00 |
| Div2AirportSeqID | 2,325,607 | 100.00 |
| Div2WheelsOn | 2,325,607 | 100.00 |
| Div2TotalGTime | 2,325,607 | 100.00 |
| Div2LongestGTime | 2,325,607 | 100.00 |
| DivActualElapsedTime | 2,319,678 | 99.74 |
| DivArrDelay | 2,319,678 | 99.74 |
| Div1WheelsOff | 2,319,634 | 99.74 |
| Div1TailNum | 2,319,634 | 99.74 |
| DivReachedDest | 2,319,000 | 99.71 |
| DivDistance | 2,319,000 | 99.71 |
| Div1Airport | 2,318,730 | 99.70 |

### 5. Invalid and suspicious records

Quarantined as genuinely invalid: **4** rows; malformed CSV rows: **0**; suspicious but kept and flagged: **1,983** rows.

| Hard rule (record quarantined) | Description | Rows |
|---|---|---|
| missing_or_unparseable_flight_date | Flight date is null or could not be parsed | 0 |
| missing_origin_or_destination | Origin or destination airport is missing | 0 |
| missing_carrier | Reporting carrier is missing | 0 |
| missing_flight_number | Flight number is missing | 0 |
| invalid_cancelled_flag | Cancelled flag is null or not 0/1 | 0 |
| invalid_diverted_flag | Diverted flag is null or not 0/1 | 0 |
| impossible_clock_time | A HHMM clock field is outside 0000-2400 or has minutes > 59 | 0 |
| negative_duration_or_distance | Taxi/air/elapsed time or distance is negative (physically impossible; negative DELAYS are valid) | 4 |

| Suspicious rule (record kept, flagged) | Description | Rows |
|---|---|---|
| cancelled_and_diverted_both | Record is flagged both cancelled and diverted | 0 |
| origin_equals_destination | Origin equals destination | 0 |
| flight_date_outside_source_month | Flight date falls outside the month of its source file | 0 |
| flight_date_components_mismatch | Year/Month/DayofMonth columns disagree with the flight date | 0 |
| dep_delay_minutes_inconsistent | DepDelayMinutes != max(DepDelay, 0) | 0 |
| dep_del15_inconsistent | DepDel15 flag disagrees with DepDelay >= 15 | 0 |
| arr_delay_minutes_inconsistent | ArrDelayMinutes != max(ArrDelay, 0) | 0 |
| arr_del15_inconsistent | ArrDel15 flag disagrees with ArrDelay >= 15 | 0 |
| cancelled_with_operational_data | Cancelled flight carries departure/arrival/air-time values | 1,972 |
| completed_missing_arrival_data | Completed flight lacks arrival time or arrival delay | 0 |
| completed_missing_departure_data | Non-cancelled flight lacks departure time or departure delay | 0 |
| cancelled_missing_cancellation_code | Cancelled flight without a cancellation code | 0 |
| cancellation_code_on_non_cancelled | Cancellation code present on a non-cancelled flight | 0 |
| actual_elapsed_less_than_air_time | ActualElapsedTime is smaller than AirTime | 0 |
| zero_distance | Distance equals zero | 0 |
| cause_delay_sum_mismatch | Sum of delay-cause minutes differs from ArrDelay by more than 1 | 11 |
| missing_scheduled_time | Scheduled departure or arrival time is missing | 0 |

### 6. Preserved record types

| Record type | Rows in clean output |
|---|---|
| Cancelled flights | 50,894 |
| Diverted flights | 6,672 |
| Negative departure delay (early departure) | 1,338,386 |
| Negative arrival delay (early arrival) | 1,390,146 |

### 7. Outlier analysis (flagged, never deleted)

Extreme delays are legitimate and are never deleted. Rows beyond 3 x IQR fences are only flagged (dep_delay_outlier / arr_delay_outlier).

**dep_delay** (minutes): n=2,276,595, min=-60, max=3,298, mean=13.71, std=58.33

| Quantile | Value |
|---|---|
| 0.01 | -15.00 |
| 0.05 | -11.00 |
| 0.25 | -6.00 |
| 0.5 | -2.00 |
| 0.75 | 10.00 |
| 0.95 | 90.00 |
| 0.99 | 221.00 |
| 0.999 | 3,298.00 |

| IQR rule | Lower fence | Upper fence | Below lower | Above upper |
|---|---|---|---|---|
| 1.5 x IQR | -30.00 | 34.00 | 132 | 298,966 |
| 3.0 x IQR | -54.00 | 58.00 | 2 | 189,813 |

| Threshold | Rows |
|---|---|
| >= 60 min | 186,551 |
| >= 180 min | 38,574 |
| >= 360 min | 8,610 |
| >= 720 min | 2,559 |
| >= 1440 min | 216 |
| <= -30 min | 188 |
| <= -60 min | 1 |
| <= -120 min | 0 |

**arr_delay** (minutes): n=2,268,105, min=-87, max=3,282, mean=8.55, std=60.64

| Quantile | Value |
|---|---|
| 0.01 | -37.00 |
| 0.05 | -28.00 |
| 0.25 | -16.00 |
| 0.5 | -6.00 |
| 0.75 | 11.00 |
| 0.95 | 92.00 |
| 0.99 | 222.00 |
| 0.999 | 3,282.00 |

| IQR rule | Lower fence | Upper fence | Below lower | Above upper |
|---|---|---|---|---|
| 1.5 x IQR | -56.50 | 51.50 | 734 | 217,226 |
| 3.0 x IQR | -97.00 | 92.00 | 0 | 114,425 |

| Threshold | Rows |
|---|---|
| >= 60 min | 189,473 |
| >= 180 min | 38,736 |
| >= 360 min | 8,489 |
| >= 720 min | 2,513 |
| >= 1440 min | 211 |
| <= -30 min | 87,501 |
| <= -60 min | 423 |
| <= -120 min | 0 |

### 8. Derived features and distributions

Derived columns: `flight_status`, `flight_year`, `flight_month`, `flight_day_of_month`, `flight_day_of_week`, `is_weekend`, `season`, `route`, `crs_dep_hour`, `dep_time_of_day`, `dep_hour`, `crs_arr_hour`, `distance_band`, `is_dep_delayed_15`, `dep_delay_category`, `is_arr_delayed_15`, `arr_delay_category`, `delay_change_in_flight`, `taxi_total_minutes`, `total_cause_delay_minutes`, `primary_delay_cause`, `dep_delay_outlier`, `arr_delay_outlier`, `dq_suspicious_reasons`, `dq_suspicious_flag_count`

| Flight status | Rows |
|---|---|
| Cancelled | 50,894 |
| Completed | 2,268,105 |
| Diverted | 6,672 |

| Arrival delay category | Rows |
|---|---|
| Cancelled | 50,894 |
| Diverted | 6,672 |
| Early | 1,390,146 |
| Minor Delay | 313,442 |
| Moderate Delay | 150,737 |
| On Time | 375,044 |
| Severe Delay | 38,736 |

Arrival delay category definition: Cancelled | Diverted | Unknown (no arrival delay) | Early (<0) | On Time (0-14) | Minor Delay (15-59) | Moderate Delay (60-179) | Severe Delay (>=180).

### 9. Final validation (re-read from the written Parquet)

Overall: **ALL CHECKS PASSED**

| Check | Result | Detail |
|---|---|---|
| parquet_row_count_matches_pipeline | PASS | "parquet rows=2325671 pipeline final rows=2325671" |
| no_hard_invalid_records_remain | PASS | {"missing_or_unparseable_flight_date": 0, "missing_origin_or_destination": 0, "missing_carrier": 0, "missing_flight_number": 0, "invalid_cancelled_flag": 0, "invalid_diverted_flag": 0, "impossible_clock_time": 0, "negati |
| record_hash_unique_no_exact_duplicates | PASS | "rows=2325671 distinct record hashes=2325671" |
| cancelled_flights_preserved | PASS | "output=50894 expected=50894" |
| diverted_flights_preserved | PASS | "output=6672 expected=6672" |
| negative_departure_delays_preserved | PASS | "output=1338386 expected=1338386" |
| negative_arrival_delays_preserved | PASS | "output=1390146 expected=1390146" |
| extreme_delays_not_deleted | PASS | "max ArrDelay output=3282.0 before write=3282.0" |
| required_fields_complete | PASS | {"flight_date": 0, "carrier": 0, "flight_number": 0, "origin": 0, "dest": 0, "cancelled": 0, "diverted": 0} |
| all_source_months_present | PASS | "rows by source_month={'2025-01': 539747, '2025-11': 570546, '2025-04': 583950, '2025-07': 631428}" |
| only_expected_source_months | PASS | ["2025-01", "2025-04", "2025-07", "2025-11"] |
| derived_features_present | PASS | "25 derived columns; missing=[]" |
| arrival_delay_category_consistent | PASS | {"cat_null": 0, "cat_bad_canc": 0, "cat_bad_div": 0, "cat_bad_unknown": 0, "cat_bad_early": 0, "cat_bad_ontime": 0} |
| row_count_reconciliation | PASS | {"rows_read_from_csv": 2325675, "malformed_quarantined": 0, "exact_duplicates_removed": 0, "hard_invalid_quarantined": 4, "final_clean_rows": 2325671, "balanced": true} |


---

## B. SAMPLE RESULTS (smoke test only - not final)

> These figures come from a ~10,000-rows-per-month sample and must not be reported as final results.

> **SAMPLE RESULTS (~10000 rows per month, smoke test only - NOT final)**  
> Status: `completed` | started 2026-12-11T20:12:25+00:00 | finished 2026-12-11T20:13:14+00:00 | elapsed 48.38 s

### 1. Row counts and reconciliation

| Step | Rows |
|---|---|
| Rows read from CSV files | 40,000 |
| Malformed CSV records quarantined | 0 |
| Exact duplicates removed (global, all source columns) | 0 |
| Genuinely invalid records quarantined | 0 |
| **Final clean rows** | 40,000 |
| Reconciliation balanced | True |

| Source month | Rows read | Final rows |
|---|---|---|
| 2025-01 | 10,000 | 10,000 |
| 2025-04 | 10,000 | 10,000 |
| 2025-07 | 10,000 | 10,000 |
| 2025-11 | 10,000 | 10,000 |

Sampling: deterministic seeded random sample per month (seed=42), capped at 10000 rows.

| Source month | Rows in source file | Rows sampled |
|---|---|---|
| 2025-01 | 539,747 | 10,000 |
| 2025-04 | 583,950 | 10,000 |
| 2025-07 | 631,428 | 10,000 |
| 2025-11 | 570,550 | 10,000 |

### 2. Schema inspection and standardisation

- Source columns kept: **77** (77 present in all four months)
- Columns dropped because they were empty in every month: Div2Airport, Div2AirportID, Div2AirportSeqID, Div2WheelsOn, Div2TotalGTime, Div2LongestGTime, Div2WheelsOff, Div2TailNum, Div3Airport, Div3AirportID, Div3AirportSeqID, Div3WheelsOn, Div3TotalGTime, Div3LongestGTime, Div3WheelsOff, Div3TailNum, Div4Airport, Div4AirportID, Div4AirportSeqID, Div4WheelsOn, Div4TotalGTime, Div4LongestGTime, Div4WheelsOff, Div4TailNum, Div5Airport, Div5AirportID, Div5AirportSeqID, Div5WheelsOn, Div5TotalGTime, Div5LongestGTime, Div5WheelsOff, Div5TailNum, _empty_col_109
- Columns present in only some months: 0
- Columns renamed to a canonical name: 0
- Unresolved column roles (analysis steps depending on them were skipped): none

Resolved roles: `actual_elapsed`=`ActualElapsedTime`, `air_time`=`AirTime`, `arr_del15`=`ArrDel15`, `arr_delay`=`ArrDelay`, `arr_delay_minutes`=`ArrDelayMinutes`, `arr_time`=`ArrTime`, `cancellation_code`=`CancellationCode`, `cancelled`=`Cancelled`, `carrier`=`Reporting_Airline`, `carrier_delay`=`CarrierDelay`, `crs_arr_time`=`CRSArrTime`, `crs_dep_time`=`CRSDepTime`, `crs_elapsed`=`CRSElapsedTime`, `day_of_month`=`DayofMonth`, `day_of_week`=`DayOfWeek`, `dep_del15`=`DepDel15`, `dep_delay`=`DepDelay`, `dep_delay_minutes`=`DepDelayMinutes`, `dep_time`=`DepTime`, `dest`=`Dest`, `distance`=`Distance`, `diverted`=`Diverted`, `flight_date`=`FlightDate`, `flight_number`=`Flight_Number_Reporting_Airline`, `flights`=`Flights`, `late_aircraft_delay`=`LateAircraftDelay`, `month`=`Month`, `nas_delay`=`NASDelay`, `origin`=`Origin`, `security_delay`=`SecurityDelay`, `tail_number`=`Tail_Number`, `taxi_in`=`TaxiIn`, `taxi_out`=`TaxiOut`, `weather_delay`=`WeatherDelay`, `wheels_off`=`WheelsOff`, `wheels_on`=`WheelsOn`, `year`=`Year`

### 3. Exact duplicates

Scope: global across all four months, all source columns compared exactly.

| Metric | Value |
|---|---|
| Rows before | 40,000 |
| Rows after | 40,000 |
| Rows removed | 0 |
| Duplicate groups | 0 |
| Largest group size | 1 |

No type-casting failures were detected.

### 4. Missing values by field applicability

Basis: after malformed-row quarantine and exact-duplicate removal, before invalid-record handling.

| Group | Applies when | Column | Applicable rows | Missing when applicable | Missing % (applicable) | Expected missing (not applicable) | Present although not applicable |
|---|---|---|---|---|---|---|---|
| departure_fields | not cancelled | DepTime | 39,112 | 0 | 0.00 | 849 | 39 |
| departure_fields | not cancelled | DepDelay | 39,112 | 0 | 0.00 | 852 | 36 |
| departure_fields | not cancelled | DepDelayMinutes | 39,112 | 0 | 0.00 | 852 | 36 |
| departure_fields | not cancelled | DepDel15 | 39,112 | 0 | 0.00 | 852 | 36 |
| departure_fields | not cancelled | TaxiOut | 39,112 | 0 | 0.00 | 882 | 6 |
| departure_fields | not cancelled | WheelsOff | 39,112 | 0 | 0.00 | 882 | 6 |
| arrival_fields | not cancelled and not diverted | ArrTime | 39,015 | 0 | 0.00 | 896 | 89 |
| arrival_fields | not cancelled and not diverted | ArrDelay | 39,015 | 0 | 0.00 | 985 | 0 |
| arrival_fields | not cancelled and not diverted | ArrDelayMinutes | 39,015 | 0 | 0.00 | 985 | 0 |
| arrival_fields | not cancelled and not diverted | ArrDel15 | 39,015 | 0 | 0.00 | 985 | 0 |
| arrival_fields | not cancelled and not diverted | TaxiIn | 39,015 | 0 | 0.00 | 896 | 89 |
| arrival_fields | not cancelled and not diverted | WheelsOn | 39,015 | 0 | 0.00 | 896 | 89 |
| arrival_fields | not cancelled and not diverted | ActualElapsedTime | 39,015 | 0 | 0.00 | 985 | 0 |
| arrival_fields | not cancelled and not diverted | AirTime | 39,015 | 0 | 0.00 | 985 | 0 |
| delay_cause_fields | completed flight with ArrDelay >= 15 | CarrierDelay | 8,401 | 0 | 0.00 | 31,599 | 0 |
| delay_cause_fields | completed flight with ArrDelay >= 15 | WeatherDelay | 8,401 | 0 | 0.00 | 31,599 | 0 |
| delay_cause_fields | completed flight with ArrDelay >= 15 | NASDelay | 8,401 | 0 | 0.00 | 31,599 | 0 |
| delay_cause_fields | completed flight with ArrDelay >= 15 | SecurityDelay | 8,401 | 0 | 0.00 | 31,599 | 0 |
| delay_cause_fields | completed flight with ArrDelay >= 15 | LateAircraftDelay | 8,401 | 0 | 0.00 | 31,599 | 0 |
| cancellation_code | cancelled | CancellationCode | 888 | 0 | 0.00 | 39,112 | 0 |
| core_required_fields | always | FlightDate | 40,000 | 0 | 0.00 | 0 | 0 |
| core_required_fields | always | Reporting_Airline | 40,000 | 0 | 0.00 | 0 | 0 |
| core_required_fields | always | Flight_Number_Reporting_Airline | 40,000 | 0 | 0.00 | 0 | 0 |
| core_required_fields | always | Origin | 40,000 | 0 | 0.00 | 0 | 0 |
| core_required_fields | always | Dest | 40,000 | 0 | 0.00 | 0 | 0 |
| core_required_fields | always | Cancelled | 40,000 | 0 | 0.00 | 0 | 0 |
| core_required_fields | always | Diverted | 40,000 | 0 | 0.00 | 0 | 0 |
| core_required_fields | always | CRSDepTime | 40,000 | 0 | 0.00 | 0 | 0 |
| core_required_fields | always | CRSArrTime | 40,000 | 0 | 0.00 | 0 | 0 |
| core_required_fields | always | CRSElapsedTime | 40,000 | 0 | 0.00 | 0 | 0 |
| core_required_fields | always | Distance | 40,000 | 0 | 0.00 | 0 | 0 |

Columns with the most missing values overall:

| Column | Null count | Null % |
|---|---|---|
| DivActualElapsedTime | 39,911 | 99.78 |
| DivArrDelay | 39,911 | 99.78 |
| Div1WheelsOff | 39,911 | 99.78 |
| Div1TailNum | 39,911 | 99.78 |
| DivReachedDest | 39,903 | 99.76 |
| DivDistance | 39,903 | 99.76 |
| Div1Airport | 39,897 | 99.74 |
| Div1AirportID | 39,897 | 99.74 |
| Div1AirportSeqID | 39,897 | 99.74 |
| Div1WheelsOn | 39,897 | 99.74 |
| Div1TotalGTime | 39,897 | 99.74 |
| Div1LongestGTime | 39,897 | 99.74 |
| FirstDepTime | 39,673 | 99.18 |
| TotalAddGTime | 39,673 | 99.18 |
| LongestAddGTime | 39,673 | 99.18 |

### 5. Invalid and suspicious records

Quarantined as genuinely invalid: **0** rows; malformed CSV rows: **0**; suspicious but kept and flagged: **39** rows.

| Hard rule (record quarantined) | Description | Rows |
|---|---|---|
| missing_or_unparseable_flight_date | Flight date is null or could not be parsed | 0 |
| missing_origin_or_destination | Origin or destination airport is missing | 0 |
| missing_carrier | Reporting carrier is missing | 0 |
| missing_flight_number | Flight number is missing | 0 |
| invalid_cancelled_flag | Cancelled flag is null or not 0/1 | 0 |
| invalid_diverted_flag | Diverted flag is null or not 0/1 | 0 |
| impossible_clock_time | A HHMM clock field is outside 0000-2400 or has minutes > 59 | 0 |
| negative_duration_or_distance | Taxi/air/elapsed time or distance is negative (physically impossible; negative DELAYS are valid) | 0 |

| Suspicious rule (record kept, flagged) | Description | Rows |
|---|---|---|
| cancelled_and_diverted_both | Record is flagged both cancelled and diverted | 0 |
| origin_equals_destination | Origin equals destination | 0 |
| flight_date_outside_source_month | Flight date falls outside the month of its source file | 0 |
| flight_date_components_mismatch | Year/Month/DayofMonth columns disagree with the flight date | 0 |
| dep_delay_minutes_inconsistent | DepDelayMinutes != max(DepDelay, 0) | 0 |
| dep_del15_inconsistent | DepDel15 flag disagrees with DepDelay >= 15 | 0 |
| arr_delay_minutes_inconsistent | ArrDelayMinutes != max(ArrDelay, 0) | 0 |
| arr_del15_inconsistent | ArrDel15 flag disagrees with ArrDelay >= 15 | 0 |
| cancelled_with_operational_data | Cancelled flight carries departure/arrival/air-time values | 39 |
| completed_missing_arrival_data | Completed flight lacks arrival time or arrival delay | 0 |
| completed_missing_departure_data | Non-cancelled flight lacks departure time or departure delay | 0 |
| cancelled_missing_cancellation_code | Cancelled flight without a cancellation code | 0 |
| cancellation_code_on_non_cancelled | Cancellation code present on a non-cancelled flight | 0 |
| actual_elapsed_less_than_air_time | ActualElapsedTime is smaller than AirTime | 0 |
| zero_distance | Distance equals zero | 0 |
| cause_delay_sum_mismatch | Sum of delay-cause minutes differs from ArrDelay by more than 1 | 0 |
| missing_scheduled_time | Scheduled departure or arrival time is missing | 0 |

### 6. Preserved record types

| Record type | Rows in clean output |
|---|---|
| Cancelled flights | 888 |
| Diverted flights | 97 |
| Negative departure delay (early departure) | 23,149 |
| Negative arrival delay (early arrival) | 24,116 |

### 7. Outlier analysis (flagged, never deleted)

Extreme delays are legitimate and are never deleted. Rows beyond 3 x IQR fences are only flagged (dep_delay_outlier / arr_delay_outlier).

**dep_delay** (minutes): n=39,148, min=-36, max=1,485, mean=13.44, std=55.81

| Quantile | Value |
|---|---|
| 0.01 | -15.00 |
| 0.05 | -11.00 |
| 0.25 | -6.00 |
| 0.5 | -2.00 |
| 0.75 | 10.00 |
| 0.95 | 91.00 |
| 0.99 | 227.00 |
| 0.999 | 1,485.00 |

| IQR rule | Lower fence | Upper fence | Below lower | Above upper |
|---|---|---|---|---|
| 1.5 x IQR | -30.00 | 34.00 | 3 | 5,107 |
| 3.0 x IQR | -54.00 | 58.00 | 0 | 3,273 |

| Threshold | Rows |
|---|---|
| >= 60 min | 3,228 |
| >= 180 min | 662 |
| >= 360 min | 147 |
| >= 720 min | 34 |
| >= 1440 min | 2 |
| <= -30 min | 7 |
| <= -60 min | 0 |
| <= -120 min | 0 |

**arr_delay** (minutes): n=39,015, min=-66, max=1,481, mean=7.99, std=57.93

| Quantile | Value |
|---|---|
| 0.01 | -38.00 |
| 0.05 | -28.00 |
| 0.25 | -16.00 |
| 0.5 | -6.00 |
| 0.75 | 10.00 |
| 0.95 | 91.00 |
| 0.99 | 226.00 |
| 0.999 | 1,481.00 |

| IQR rule | Lower fence | Upper fence | Below lower | Above upper |
|---|---|---|---|---|
| 1.5 x IQR | -55.00 | 49.00 | 10 | 3,814 |
| 3.0 x IQR | -94.00 | 88.00 | 0 | 2,058 |

| Threshold | Rows |
|---|---|
| >= 60 min | 3,184 |
| >= 180 min | 658 |
| >= 360 min | 141 |
| >= 720 min | 31 |
| >= 1440 min | 2 |
| <= -30 min | 1,468 |
| <= -60 min | 2 |
| <= -120 min | 0 |

### 8. Derived features and distributions

Derived columns: `flight_status`, `flight_year`, `flight_month`, `flight_day_of_month`, `flight_day_of_week`, `is_weekend`, `season`, `route`, `crs_dep_hour`, `dep_time_of_day`, `dep_hour`, `crs_arr_hour`, `distance_band`, `is_dep_delayed_15`, `dep_delay_category`, `is_arr_delayed_15`, `arr_delay_category`, `delay_change_in_flight`, `taxi_total_minutes`, `total_cause_delay_minutes`, `primary_delay_cause`, `dep_delay_outlier`, `arr_delay_outlier`, `dq_suspicious_reasons`, `dq_suspicious_flag_count`

| Flight status | Rows |
|---|---|
| Cancelled | 888 |
| Completed | 39,015 |
| Diverted | 97 |

| Arrival delay category | Rows |
|---|---|
| Cancelled | 888 |
| Diverted | 97 |
| Early | 24,116 |
| Minor Delay | 5,217 |
| Moderate Delay | 2,526 |
| On Time | 6,498 |
| Severe Delay | 658 |

Arrival delay category definition: Cancelled | Diverted | Unknown (no arrival delay) | Early (<0) | On Time (0-14) | Minor Delay (15-59) | Moderate Delay (60-179) | Severe Delay (>=180).

### 9. Final validation (re-read from the written Parquet)

Overall: **ALL CHECKS PASSED**

| Check | Result | Detail |
|---|---|---|
| parquet_row_count_matches_pipeline | PASS | "parquet rows=40000 pipeline final rows=40000" |
| no_hard_invalid_records_remain | PASS | {"missing_or_unparseable_flight_date": 0, "missing_origin_or_destination": 0, "missing_carrier": 0, "missing_flight_number": 0, "invalid_cancelled_flag": 0, "invalid_diverted_flag": 0, "impossible_clock_time": 0, "negati |
| record_hash_unique_no_exact_duplicates | PASS | "rows=40000 distinct record hashes=40000" |
| cancelled_flights_preserved | PASS | "output=888 expected=888" |
| diverted_flights_preserved | PASS | "output=97 expected=97" |
| negative_departure_delays_preserved | PASS | "output=23149 expected=23149" |
| negative_arrival_delays_preserved | PASS | "output=24116 expected=24116" |
| extreme_delays_not_deleted | PASS | "max ArrDelay output=1481.0 before write=1481.0" |
| required_fields_complete | PASS | {"flight_date": 0, "carrier": 0, "flight_number": 0, "origin": 0, "dest": 0, "cancelled": 0, "diverted": 0} |
| all_source_months_present | PASS | "rows by source_month={'2025-01': 10000, '2025-11': 10000, '2025-04': 10000, '2025-07': 10000}" |
| only_expected_source_months | PASS | ["2025-01", "2025-04", "2025-07", "2025-11"] |
| derived_features_present | PASS | "25 derived columns; missing=[]" |
| arrival_delay_category_consistent | PASS | {"cat_null": 0, "cat_bad_canc": 0, "cat_bad_div": 0, "cat_bad_unknown": 0, "cat_bad_early": 0, "cat_bad_ontime": 0} |
| row_count_reconciliation | PASS | {"rows_read_from_csv": 40000, "malformed_quarantined": 0, "exact_duplicates_removed": 0, "hard_invalid_quarantined": 0, "final_clean_rows": 40000, "balanced": true} |

