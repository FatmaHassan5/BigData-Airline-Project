"""Self-test for the Member 3 pipeline using SMALL SYNTHETIC data only.

Builds four tiny BTS-like ZIP files (with planted problems: exact duplicates incl. a cross-month
duplicate, invalid records, a malformed row, cancelled/diverted flights, negative delays, an extreme
delay, and a differently-named schema in the November file), runs sample and full modes in a temporary
folder, and checks that every planted problem is handled as specified.

Synthetic results are never written to the real reports/ or data/ folders.
"""
from __future__ import annotations

import csv
import random
import sys
import tempfile
import zipfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import member3_pipeline as m3  # noqa: E402

BASE_COLS = ["Year", "Quarter", "Month", "DayofMonth", "DayOfWeek", "FlightDate", "Reporting_Airline",
             "Flight_Number_Reporting_Airline", "Origin", "Dest", "CRSDepTime", "DepTime", "DepDelay",
             "DepDelayMinutes", "DepDel15", "TaxiOut", "WheelsOff", "WheelsOn", "TaxiIn", "CRSArrTime",
             "ArrTime", "ArrDelay", "ArrDelayMinutes", "ArrDel15", "Cancelled", "CancellationCode",
             "Diverted", "CRSElapsedTime", "ActualElapsedTime", "AirTime", "Flights", "Distance",
             "CarrierDelay", "WeatherDelay", "NASDelay", "SecurityDelay", "LateAircraftDelay", "OriginCityName"]
AIRPORTS = ["JFK", "LAX", "ORD", "ATL", "DFW", "DEN", "SEA", "MIA"]
MONTHS = {"2025_01": (1, 31), "2025_04": (4, 30), "2025_07": (7, 31), "2025_11": (11, 30)}
NOV_RENAMES = {"FlightDate": "FL_DATE", "Reporting_Airline": "OP_UNIQUE_CARRIER",
               "Flight_Number_Reporting_Airline": "OP_CARRIER_FL_NUM"}


def hhmm(minutes):
    minutes %= 1440
    return f"{minutes // 60:02d}{minutes % 60:02d}"


def make_row(rng, month, days, idx, kind="normal"):
    day = rng.randint(1, days)
    date = f"2025-{month:02d}-{day:02d}"
    origin, dest = rng.sample(AIRPORTS, 2)
    crs_dep = rng.randint(300, 1300)
    dur = rng.randint(60, 300)
    row = dict.fromkeys(BASE_COLS, "")
    row.update(Year="2025", Quarter=str((month - 1) // 3 + 1), Month=str(month), DayofMonth=str(day),
               DayOfWeek=str(rng.randint(1, 7)), FlightDate=date, Reporting_Airline=rng.choice(["AA", "DL", "UA"]),
               Flight_Number_Reporting_Airline=str(1000 + idx), Origin=origin, Dest=dest,
               OriginCityName=f"City {origin}, XX", CRSDepTime=hhmm(crs_dep), CRSArrTime=hhmm(crs_dep + dur),
               CRSElapsedTime=f"{dur}.00", Flights="1.00", Distance=f"{dur * 6}.00", Cancelled="0.00",
               Diverted="0.00")
    if kind == "cancelled":
        row.update(Cancelled="1.00", CancellationCode=rng.choice("ABC"))
        return row
    dep_delay = rng.randint(-20, 200)
    taxi_out, taxi_in, air = rng.randint(8, 25), rng.randint(4, 15), dur - 20
    row.update(DepTime=hhmm(crs_dep + dep_delay), DepDelay=f"{dep_delay}.00", DepDelayMinutes=f"{max(dep_delay, 0)}.00",
               DepDel15="1.00" if dep_delay >= 15 else "0.00", TaxiOut=f"{taxi_out}.00",
               WheelsOff=hhmm(crs_dep + dep_delay + taxi_out))
    if kind == "diverted":
        row.update(Diverted="1.00")
        return row
    arr_delay = dep_delay + rng.randint(-15, 15)
    row.update(WheelsOn=hhmm(crs_dep + dep_delay + taxi_out + air), TaxiIn=f"{taxi_in}.00",
               ArrTime=hhmm(crs_dep + dur + arr_delay), ArrDelay=f"{arr_delay}.00",
               ArrDelayMinutes=f"{max(arr_delay, 0)}.00", ArrDel15="1.00" if arr_delay >= 15 else "0.00",
               ActualElapsedTime=f"{air + taxi_out + taxi_in}.00", AirTime=f"{air}.00")
    if arr_delay >= 15:
        a = rng.randint(0, arr_delay)
        b = rng.randint(0, arr_delay - a)
        row.update(CarrierDelay=f"{a}.00", WeatherDelay=f"{b}.00", NASDelay="0.00", SecurityDelay="0.00",
                   LateAircraftDelay=f"{arr_delay - a - b}.00")
    return row


def build_synthetic_project(root: Path, per_month=300, seed=7):
    rng = random.Random(seed)
    zdir = root / "data" / "raw_zip"
    zdir.mkdir(parents=True, exist_ok=True)
    truth = {"unique_valid_rows": 0, "cancelled": 0, "diverted": 0, "dep_neg": 0, "arr_neg": 0,
             "dups": 0, "hard": 0, "malformed": 0, "raw_lines": 0, "arr_max": None}
    jan_row_to_copy = None
    for tag, (month, days) in MONTHS.items():
        rows = []
        for i in range(per_month):
            kind = rng.choices(["normal", "cancelled", "diverted"], [0.92, 0.05, 0.03])[0]
            rows.append(make_row(rng, month, days, month * 1000 + i, kind))
        valid_rows = list(rows)
        extra_lines = []
        if tag == "2025_01":
            rows[10].update(ArrDelay="2100.00", ArrDelayMinutes="2100.00", ArrDel15="1.00")
            rows[10].update(CarrierDelay="2100.00", WeatherDelay="0.00", NASDelay="0.00", SecurityDelay="0.00",
                            LateAircraftDelay="0.00")
            rows[11].update(DepDelayMinutes="99.00")
            jan_row_to_copy = dict(rows[0])
            extra_lines += [dict(rows[1 + k]) for k in range(5)]
            truth["dups"] += 5
            bad = make_row(rng, month, days, 9001)
            bad.update(Cancelled="2.00")
            extra_lines.append(("bad", bad))
        if tag == "2025_04":
            extra_lines.append(dict(jan_row_to_copy))
            truth["dups"] += 1
            bad = make_row(rng, month, days, 9002)
            bad.update(CRSDepTime="2575")
            extra_lines.append(("bad", bad))
        if tag == "2025_07":
            for k in range(2):
                bad = make_row(rng, month, days, 9003 + k)
                bad.update(Origin="")
                extra_lines.append(("bad", bad))
        if tag == "2025_11":
            bad = make_row(rng, month, days, 9005)
            bad.update(TaxiOut="-5.00")
            extra_lines.append(("bad", bad))
        for r in valid_rows:
            truth["unique_valid_rows"] += 1
            truth["cancelled"] += r["Cancelled"] == "1.00"
            truth["diverted"] += r["Diverted"] == "1.00"
            if r["DepDelay"] and float(r["DepDelay"]) < 0:
                truth["dep_neg"] += 1
            if r["ArrDelay"] and float(r["ArrDelay"]) < 0:
                truth["arr_neg"] += 1
            if r["ArrDelay"]:
                v = float(r["ArrDelay"])
                truth["arr_max"] = v if truth["arr_max"] is None else max(truth["arr_max"], v)
        out_rows = list(rows)
        for e in extra_lines:
            if isinstance(e, tuple):
                out_rows.append(e[1])
                truth["hard"] += 1
            else:
                out_rows.append(e)
        header = list(BASE_COLS)
        if tag == "2025_11":
            header = [NOV_RENAMES.get(c, c) for c in header]
            out_rows = [{NOV_RENAMES.get(k, k): v for k, v in r.items()} for r in out_rows]
            rng.shuffle(header)
            for r in out_rows:
                if r.get("FL_DATE"):
                    y, mm, dd = r["FL_DATE"].split("-")
                    r["FL_DATE"] = f"{int(mm)}/{int(dd)}/{y} 12:00:00 AM"
        csv_path = root / f"T_ONTIME_{tag}.csv"
        with open(csv_path, "w", newline="", encoding="utf-8") as fh:
            w = csv.writer(fh)
            w.writerow(header + [""])
            for r in out_rows:
                w.writerow([r.get(c, "") for c in header] + [""])
            if tag == "2025_04":
                fh.write("2025,2,4,5,6,2025-04-05,AA,7777,JFK,LAX,0800,0805,5.00,5.00,0.00,10.00,0815,1100,5.00,1100,1105,"
                         "5.00,5.00,0.00,0.00,,0.00,300.00,300.00,280.00,1.00,2475.00,,,,,,City JFK,EXTRA,EXTRA,EXTRA,EXTRA\n")
                truth["malformed"] += 1
        with zipfile.ZipFile(zdir / f"flights_{tag}.zip", "w", zipfile.ZIP_DEFLATED) as zf:
            zf.write(csv_path, "T_ONTIME_REPORTING.csv")
        csv_path.unlink()
        truth["raw_lines"] += len(out_rows)
    return truth


def main():
    failures = []

    def expect(name, cond, detail=""):
        print(("PASS" if cond else "FAIL"), "-", name, detail)
        if not cond:
            failures.append(name)

    with tempfile.TemporaryDirectory(prefix="member3_selftest_") as tmp:
        root = Path(tmp) / "BigData_Airline_Project"
        m3.ensure_project_dirs(root)
        truth = build_synthetic_project(root)
        print("Synthetic ground truth:", truth)
        full = m3.run_pipeline(root, "full", driver_memory="2g", shuffle_partitions=8)
        rc = full["row_counts"]
        final_expected = truth["raw_lines"] + truth["malformed"] - truth["dups"] - truth["hard"] - truth["malformed"]
        expect("full: status completed", full["status"] == "completed", full["status"])
        expect("full: all internal validation checks pass", full["validation"]["all_passed"],
               [c["check"] for c in full["validation"]["checks"] if not c["passed"]])
        expect("full: malformed row quarantined", rc["malformed_quarantined"] == truth["malformed"],
               f"{rc['malformed_quarantined']} vs {truth['malformed']}")
        expect("full: exact duplicates removed globally (incl. cross-month)",
               rc["exact_duplicates_removed"] == truth["dups"], f"{rc['exact_duplicates_removed']} vs {truth['dups']}")
        expect("full: hard-invalid records quarantined", rc["hard_invalid_quarantined"] == truth["hard"],
               f"{rc['hard_invalid_quarantined']} vs {truth['hard']}")
        expect("full: final row count", rc["final_clean_rows"] == truth["unique_valid_rows"],
               f"{rc['final_clean_rows']} vs {truth['unique_valid_rows']}")
        pe = full["preservation_expected_in_clean_output"]
        expect("full: cancelled preserved", pe["cancelled"] == truth["cancelled"], f"{pe['cancelled']} vs {truth['cancelled']}")
        expect("full: diverted preserved", pe["diverted"] == truth["diverted"], f"{pe['diverted']} vs {truth['diverted']}")
        expect("full: negative delays preserved", pe["dep_neg"] == truth["dep_neg"] and pe["arr_neg"] == truth["arr_neg"])
        expect("full: extreme delay (2100 min) kept", pe["arr_max"] == truth["arr_max"] == 2100.0, str(pe["arr_max"]))
        expect("full: schema harmonised (Nov aliases mapped)",
               full["schema"]["roles"]["flight_date"] == "FlightDate" and not full["schema"]["unresolved_roles"] == ["flight_date"],
               str(full["schema"]["renamed_columns"][:3]))
        expect("full: trailing empty column dropped", len(full["schema"]["dropped_empty_columns"]) >= 1)
        expect("full: suspicious row flagged but kept",
               full["invalid"]["suspicious_rule_counts"].get("dep_delay_minutes_inconsistent", 0) >= 1)
        expect("full: all four months present", all(full["row_counts"]["rows_by_month_final"].get(m, 0) > 0
                                                    for m in ("2025-01", "2025-04", "2025-07", "2025-11")))
        sample = m3.run_pipeline(root, "sample", sample_rows=100, driver_memory="2g", shuffle_partitions=8)
        expect("sample: status completed and validated", sample["status"] == "completed" and sample["validation"]["all_passed"],
               sample["status"])
        expect("sample: labelled as sample", sample["is_sample"] and "SAMPLE" in sample["label"])
        expect("sample: approx 100 rows per month read",
               all(90 <= v <= 100 for v in sample["row_counts"]["rows_by_month_read"].values()),
               str(sample["row_counts"]["rows_by_month_read"]))
        import generate_member3_reports as gen
        gen.main(root)
        for name in ("Member_3_Cleaning_Methodology.md", "Member_3_Data_Quality_Report.md", "Member_3_Execution_Summary.md"):
            expect(f"reports: {name} generated", (root / "reports" / name).exists())
    print("\nSELF-TEST RESULT:", "ALL PASSED" if not failures else f"FAILED -> {failures}")
    return 0 if not failures else 1


if __name__ == "__main__":
    sys.exit(main())
