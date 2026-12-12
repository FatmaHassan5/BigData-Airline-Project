# Member 4 - Execution Summary
Feature Engineering, EDA and Advanced Analytics Preparation

## 1. Implementation
- Notebook: `notebooks/Member_4_Feature_Engineering_EDA.ipynb` (executed, outputs preserved, ends with `spark.stop()`).
- Input: Member 3 output `data/processed/flights_clean_full.parquet` (included in the delivered folder, unchanged).
- Executed on the full data with PySpark 3.5.5, local mode, Linux; total runtime about 2 minutes on a single CPU core. It has not been executed on Windows.
- Techniques: PySpark DataFrames, Spark SQL, broadcast and shuffle joins, aggregations, filtering, exact percentiles, correlations.

## 2. Record counts
| Stage | Rows |
|---|---:|
| Cleaned input | 2,325,671 |
| Excluded (cancelled or diverted) | 57,566 |
| Completed flights | 2,268,105 |
| Dropped for missing values | 0 |
| Model dataset | 2,268,105 |
| Target 0 (arrival delay < 15 min) | 1,765,190 (77.83%) |
| Target 1 (arrival delay >= 15 min) | 502,915 (22.17%) |

## 3. New features
Member 3 had already created 25 derived columns; they were reused, not recreated.

| Feature | Definition |
|---|---|
| scheduled_departure_period | Early Morning 05-08, Late Morning 09-11, Early Afternoon 12-14, Late Afternoon 15-17, Evening 18-21, Night 22-04 |
| is_peak_departure | 1 if scheduled hour is 06-09 or 16-19 (project definition) |
| departure_hour_group | 3-hour blocks |
| route_type | Alias of `distance_band` (Short / Medium / Long); not in the model dataset |
| scheduled_flight_duration_group | <90, 90-179, 180-299, >=300 minutes |
| carrier_route | Carrier_Origin_Dest |
| is_holiday_period | Within 3 days of New Year, MLK Day, Easter, 4 July, Veterans Day or Thanksgiving |
| origin_hour_scheduled_departures | Scheduled departures at the origin in the same date and hour |
| dest_hour_scheduled_arrivals | Scheduled arrivals at the destination for the same flight date and hour |
| route_scheduled_flights | Scheduled flights on the route in the four months. **EDA only, excluded from the model dataset** (a time-based split would see future schedules) |

Traffic counts use the timetable only (cancelled flights included), never delay outcomes, and cover only BTS reporting carriers.

## 4. Metric definitions
- Cancellation rate: cancelled / all scheduled flights.
- Average departure delay: non-cancelled flights. Average arrival delay and delayed %: completed flights.
- Airport rankings need at least 1,000 flights; route and carrier-route rankings at least 200.

## 5. Main findings
| Question | Evidence |
|---|---|
| Airlines | Delayed share: Frontier 28.09% (highest), PSA 26.75%, American 25.84%; Hawaiian 17.59% (lowest) |
| Time of departure | 9.31% at 05:00 rising to 32.09% at 19:00 |
| Month | July 28.89% vs January 18.79% |
| Day of week | Sunday highest (26.03%), Tuesday lowest (18.43%) |
| Distance | Short 21.17%, Medium 22.99%, Long 21.45%; correlation with arrival delay -0.015 |
| Delay causes (minutes) | Late Aircraft 38.82%, Carrier 32.16%, NAS 22.21%, Weather 6.67%, Security 0.14% |
| Airports | Highest mean arrival delay: SFB 27.03 min; highest cancellation rate: ASE 5.89% (DCA 5.71%) |
| Routes | Most often delayed: DCA-CVG 43.63%; highest mean arrival delay: DFW-HNL 42.91 min |
| Statistics | ArrDelay mean 8.56, median -6, std 60.64; DepDelay mean 13.65, median -2, std 58.15 |

- The mean is well above the median because both delay variables are strongly right-skewed.
- The fixed peak-hour flag shows no extra delay (21.42% peak vs 22.93% off-peak): the morning peak is punctual. Hour of day is more informative.
- Carrier is the cause touching the most delayed flights (52.39%), while Late Aircraft accounts for the most minutes. One flight can have several causes.

These are descriptive associations, not causal proof. Four months, one per season, do not represent full seasons or a full year.

## 6. Handoff to Member 5
- Dataset: `data/processed/flight_delay_model_data.parquet` (about 34 MB).
- Feature lists: `reports/member4_feature_manifest.json` (14 core features from the task plus 8 optional ones). `flight_date` is metadata, not a feature.
- Chart data: `reports/member4_tables/*.csv`; full summary: `reports/member4_eda_results.json`.
- No encoding, splitting, training, evaluation or charts were done; these are Member 5's tasks.
- Do not add route volume or historical delay rates computed on the full data; compute them from the training split only.
- Fit StringIndexer / OneHotEncoder on the training split only. `carrier_route` has 12,266 categories and is optional.
- The classes are imbalanced: report Precision, Recall, F1 and AUC in addition to Accuracy.
- `season` and `flight_month` carry identical information in this data.

## 7. How to run
1. Python 3.10 or 3.11, JDK 17, `pip install -r requirements_member4.txt`.
2. Make sure `data/processed/flights_clean_full.parquet` exists.
3. Open the notebook and choose **Run All**, or run `run_member4.bat`.
4. Optional, with HDFS started: `upload_member4_to_hdfs.bat`.

Optional environment variables: `MEMBER4_INPUT` (local or HDFS input path), `MEMBER4_DRIVER_MEMORY` (default 6g).
