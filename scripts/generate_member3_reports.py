"""Generate the three Member 3 Markdown reports.

Statistics are read ONLY from reports/stats/member3_{sample,full}_stats.json, which are written by a
genuine local Spark execution of the pipeline. If a file does not exist, the corresponding section is
marked PENDING and no numbers are shown. Sample statistics are always labelled as sample results.
"""
from __future__ import annotations

import json
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import member3_pipeline as m3  # noqa: E402

PENDING_FULL = ("**STATUS: PENDING EXECUTION.** The full-mode pipeline has not been run on this machine yet, so "
                "no final statistics exist. Run `python scripts\\run_member3.py --mode full` and then "
                "`python scripts\\generate_member3_reports.py`.")
PENDING_SAMPLE = ("**STATUS: PENDING EXECUTION.** The sample-mode pipeline has not been run yet. "
                  "Run `python scripts\\run_member3.py --mode sample`.")


def fmt(n):
    if n is None:
        return "n/a"
    if isinstance(n, bool):
        return str(n)
    if isinstance(n, int):
        return f"{n:,}"
    if isinstance(n, float):
        return f"{n:,.2f}"
    return str(n)


def table(headers, rows):
    out = ["| " + " | ".join(headers) + " |", "|" + "|".join("---" for _ in headers) + "|"]
    for r in rows:
        out.append("| " + " | ".join(fmt(x) if not isinstance(x, str) else x.replace("|", "\\|") for x in r) + " |")
    return "\n".join(out)


def load_stats(root):
    out = {}
    for mode in ("full", "sample"):
        p = Path(root) / "reports" / "stats" / f"member3_{mode}_stats.json"
        out[mode] = json.loads(p.read_text(encoding="utf-8")) if p.exists() else None
    return out


def banner(s):
    if s is None:
        return ""
    return (f"> **{s['label']}**  \n> Status: `{s['status']}` | started {s['started_at']} | "
            f"finished {s['finished_at']} | elapsed {fmt(s['elapsed_seconds'])} s")


def render_results(s):
    L = [banner(s), ""]
    rc = s["row_counts"]
    L += ["### 1. Row counts and reconciliation", "",
          table(["Step", "Rows"], [
              ["Rows read from CSV files", rc["rows_read_from_csv"]],
              ["Malformed CSV records quarantined", rc["malformed_quarantined"]],
              ["Exact duplicates removed (global, all source columns)", rc["exact_duplicates_removed"]],
              ["Genuinely invalid records quarantined", rc["hard_invalid_quarantined"]],
              ["**Final clean rows**", rc["final_clean_rows"]],
              ["Reconciliation balanced", str(rc["balanced"])]]), "",
          table(["Source month", "Rows read", "Final rows"],
                [[k, rc["rows_by_month_read"].get(k), rc["rows_by_month_final"].get(k)]
                 for k in sorted(rc["rows_by_month_read"])]), ""]
    if s["is_sample"]:
        L += ["Sampling: " + s["sampling_method"] + ".", "",
              table(["Source month", "Rows in source file", "Rows sampled"],
                    [[k, v.get("rows_in_source_file"), v["rows_in_pipeline_after_read"]]
                     for k, v in sorted(s["inputs"].items())]), ""]
    sc = s["schema"]
    L += ["### 2. Schema inspection and standardisation", "",
          f"- Source columns kept: **{sc['source_column_count']}** ({sc['common_columns_count']} present in all four months)",
          f"- Columns dropped because they were empty in every month: {', '.join(sc['dropped_empty_columns']) or 'none'}",
          f"- Columns present in only some months: {len(sc['partial_columns'])}",
          f"- Columns renamed to a canonical name: {len(sc['renamed_columns'])}",
          f"- Unresolved column roles (analysis steps depending on them were skipped): "
          f"{', '.join(sc['unresolved_roles']) or 'none'}", "",
          "Resolved roles: " + ", ".join(f"`{k}`=`{v}`" for k, v in sorted(sc["roles"].items())), ""]
    d = s["duplicates"]
    L += ["### 3. Exact duplicates", "",
          f"Scope: {d['scope']}.", "",
          table(["Metric", "Value"], [["Rows before", d["rows_before"]], ["Rows after", d["rows_after"]],
                                      ["Rows removed", d["rows_removed"]], ["Duplicate groups", d["duplicate_groups"]],
                                      ["Largest group size", d["largest_group_size"]]]), ""]
    if s["cast_failures"]:
        L += ["Values that could not be cast (set to null, rows kept):", "",
              table(["Column", "Non-null raw values that failed casting"], [[k, v] for k, v in s["cast_failures"].items()]), ""]
    else:
        L += ["No type-casting failures were detected.", ""]
    mp = s["missing_profile"]
    L += ["### 4. Missing values by field applicability", "", f"Basis: {mp['basis']}.", "",
          table(["Group", "Applies when", "Column", "Applicable rows", "Missing when applicable",
                 "Missing % (applicable)", "Expected missing (not applicable)", "Present although not applicable"],
                [[g["group"], g["applies_when"], g["column"], g["applicable_rows"], g["missing_when_applicable"],
                  g["missing_when_applicable_pct"], g["expected_missing_when_not_applicable"],
                  g["present_when_not_applicable"]] for g in mp["applicability_groups"]]), "",
          "Columns with the most missing values overall:", "",
          table(["Column", "Null count", "Null %"],
                [[g["column"], g["null_count"], g["null_pct"]]
                 for g in sorted(mp["all_columns"], key=lambda x: -x["null_count"])[:15]]), ""]
    iv = s["invalid"]
    L += ["### 5. Invalid and suspicious records", "",
          f"Quarantined as genuinely invalid: **{fmt(iv['hard_invalid_rows_quarantined'])}** rows; "
          f"malformed CSV rows: **{fmt(iv['malformed_csv_rows_quarantined'])}**; "
          f"suspicious but kept and flagged: **{fmt(iv['suspicious_rows_kept_and_flagged'])}** rows.", "",
          table(["Hard rule (record quarantined)", "Description", "Rows"],
                [[k, iv["rule_descriptions"].get(k, ""), v] for k, v in iv["hard_rule_counts"].items()]), "",
          table(["Suspicious rule (record kept, flagged)", "Description", "Rows"],
                [[k, iv["rule_descriptions"].get(k, ""), v] for k, v in iv["suspicious_rule_counts"].items()]), ""]
    if iv["hard_rules_not_evaluable_missing_columns"] or iv["suspicious_rules_not_evaluable_missing_columns"]:
        L += ["Rules not evaluated because the needed columns do not exist: "
              + ", ".join(iv["hard_rules_not_evaluable_missing_columns"] + iv["suspicious_rules_not_evaluable_missing_columns"]), ""]
    ex = s["preservation_expected_in_clean_output"]
    L += ["### 6. Preserved record types", "",
          table(["Record type", "Rows in clean output"],
                [["Cancelled flights", ex["cancelled"]], ["Diverted flights", ex["diverted"]],
                 ["Negative departure delay (early departure)", ex["dep_neg"]],
                 ["Negative arrival delay (early arrival)", ex["arr_neg"]]]), ""]
    L += ["### 7. Outlier analysis (flagged, never deleted)", "", s["outliers"]["policy"], ""]
    for role in ("dep_delay", "arr_delay"):
        o = s["outliers"].get(role)
        if not o:
            continue
        q = o["quantiles"]
        L += [f"**{role}** (minutes): n={fmt(o['non_null_count'])}, min={fmt(o['min'])}, max={fmt(o['max'])}, "
              f"mean={fmt(o['mean'])}, std={fmt(o['stddev'])}", "",
              table(["Quantile", "Value"], [[k, v] for k, v in q.items()]), ""]
        if "fence_1.5" in o:
            L += [table(["IQR rule", "Lower fence", "Upper fence", "Below lower", "Above upper"],
                        [[k.replace("fence_", "") + " x IQR", o[k]["lower"], o[k]["upper"], o[k]["below_lower"],
                          o[k]["above_upper"]] for k in ("fence_1.5", "fence_3.0")]), ""]
        L += [table(["Threshold", "Rows"],
                    [[f">= {k} min", v] for k, v in o["counts_at_or_above_minutes"].items()] +
                    [[f"<= -{k} min", v] for k, v in o["counts_at_or_below_minus_minutes"].items()]), ""]
    v = s["validation"]
    L += ["### 8. Derived features and distributions", "",
          "Derived columns: " + ", ".join(f"`{c}`" for c in s["derived_columns"]), "",
          table(["Flight status", "Rows"], [[k, c] for k, c in sorted(v["flight_status_distribution"].items())]), "",
          table(["Arrival delay category", "Rows"], [[k, c] for k, c in sorted(v["arr_delay_category_distribution"].items())]), "",
          f"Arrival delay category definition: {m3.ARR_CATEGORY_DOC}.", ""]
    L += ["### 9. Final validation (re-read from the written Parquet)", "",
          f"Overall: **{'ALL CHECKS PASSED' if v['all_passed'] else 'SOME CHECKS FAILED'}**", "",
          table(["Check", "Result", "Detail"],
                [[c["check"], "PASS" if c["passed"] else "FAIL", json.dumps(c["detail"], default=str)[:220]]
                 for c in v["checks"]]), ""]
    return "\n".join(L)


def methodology():
    hard = [[x["name"], x["desc"]] for x in m3.HARD_RULES]
    susp = [[x["name"], x["desc"]] for x in m3.SUSPICIOUS_RULES]
    app = [[g, cond, ", ".join(roles)] for g, cond, roles, _ in m3.APPLICABILITY]
    return f"""# Member 3 - Data Cleaning Methodology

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

{table(["Field group", "Value expected when", "Roles"], app)}

## 4. Invalid-record rules

**Hard rules - record quarantined (genuinely impossible or unusable):**

{table(["Rule", "Description"], hard)}

**Suspicious rules - record kept, listed in `dq_suspicious_reasons`:**

{table(["Rule", "Description"], susp)}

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
| `dep_delay_category`, `arr_delay_category` | {m3.ARR_CATEGORY_DOC} |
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
"""


def data_quality(stats):
    L = ["# Member 3 - Data Quality Report", "",
         f"Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')} (local time). All numbers below come from actual local Spark execution "
         "recorded in `reports/stats/`. Nothing is estimated.", "",
         "## A. FULL RESULTS (final)", ""]
    L.append(render_results(stats["full"]) if stats["full"] else PENDING_FULL)
    L += ["", "---", "", "## B. SAMPLE RESULTS (smoke test only - not final)", ""]
    if stats["sample"]:
        L += ["> These figures come from a ~10,000-rows-per-month sample and must not be reported as final results.", "",
              render_results(stats["sample"])]
    else:
        L.append(PENDING_SAMPLE)
    return "\n".join(L) + "\n"


def execution_summary(stats):
    rows = []
    for mode in ("sample", "full"):
        s = stats[mode]
        rows.append([mode.upper(), "PENDING - not executed" if s is None else s["status"],
                     "-" if s is None else s["finished_at"], "-" if s is None else s["elapsed_seconds"],
                     "-" if s is None else s["row_counts"]["final_clean_rows"],
                     "-" if s is None else ("ALL PASSED" if s["validation"]["all_passed"] else "FAILURES")])
    L = ["# Member 3 - Execution Summary", "",
         f"Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')} (local time)", "",
         "Status values: `PENDING` means the pipeline has not been run; any other status reflects a genuine local execution.", "",
         table(["Mode", "Status", "Finished (UTC)", "Elapsed (s)", "Final rows", "Validation"], rows), ""]
    for mode in ("sample", "full"):
        s = stats[mode]
        L += [f"## {mode.upper()} run", ""]
        if s is None:
            L += [PENDING_SAMPLE if mode == "sample" else PENDING_FULL, ""]
            continue
        env = s["environment"]
        L += [f"**{s['label']}**", "",
              table(["Environment", "Value"], [["Python", env["python"]], ["PySpark", env["pyspark"]], ["Java", env["java"]],
                                              ["Platform", env["platform"]], ["Driver memory", env["driver_memory"]],
                                              ["Shuffle partitions", env["shuffle_partitions"]], ["Cores", env["cores"]]]), "",
              table(["Stage", "Seconds"], [[k, v] for k, v in s["timings_seconds"].items()]), "",
              table(["Output", "Path"], [[k, f"`{v}`"] for k, v in s["outputs"].items() if v]), "",
              "Cleaning decisions (row counts per step):", "",
              table(["Step", "Decision", "Rows before", "Rows after"],
                    [[d["step"], d["decision"], d["rows_before"], d["rows_after"]] for d in s["cleaning_decisions"]]), ""]
    L += ["## How to run", "", "```", "python scripts\\run_member3.py --mode sample", "python scripts\\run_member3.py --mode full", "```", ""]
    return "\n".join(L)


def main(root=None):
    root = Path(root) if root else Path(__file__).resolve().parent.parent
    (root / "reports").mkdir(parents=True, exist_ok=True)
    stats = load_stats(root)
    (root / "reports" / "Member_3_Cleaning_Methodology.md").write_text(methodology(), encoding="utf-8")
    (root / "reports" / "Member_3_Data_Quality_Report.md").write_text(data_quality(stats), encoding="utf-8")
    (root / "reports" / "Member_3_Execution_Summary.md").write_text(execution_summary(stats), encoding="utf-8")
    print("Reports written to", root / "reports")
    print("  full stats:", "found" if stats["full"] else "PENDING", "| sample stats:", "found" if stats["sample"] else "PENDING")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else None)
