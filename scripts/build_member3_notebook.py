"""Generate notebooks/Member_3_Data_Cleaning_Preprocessing.ipynb.

The notebook explains the cleaning stages (Markdown cells) and DISPLAYS the statistics that real pipeline
runs already saved in reports/stats/*.json. Running it top to bottom does NOT start Spark and does NOT
run Sample or Full mode. Pipeline execution is available only by explicitly setting RUN_SAMPLE / RUN_FULL
to True in the setup cell (the first code cell). The notebook is written without stored outputs.
"""
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def md(text):
    return {"cell_type": "markdown", "metadata": {}, "source": text.strip("\n").splitlines(keepends=True)}


def code(text):
    assert "#" not in text, "code cells must not contain comments"
    return {"cell_type": "code", "execution_count": None, "metadata": {}, "outputs": [],
            "source": text.strip("\n").splitlines(keepends=True)}


CELLS = [
    md("""
# Member 3 - Data Cleaning & Preprocessing
**Project:** Airline Flight Delays and Operational Performance (BTS 2025: January, April, July, November)

This notebook documents and displays the results of the Member 3 PySpark cleaning pipeline.

* Running the notebook from top to bottom only **reads** the statistics files already written by real pipeline runs
  (`reports/stats/member3_sample_stats.json` and `reports/stats/member3_full_stats.json`).
* It does **not** start Spark and does **not** execute Sample or Full mode.
* The pipeline can be re-run from this notebook only by deliberately switching a flag in the setup cell.
* No output is stored inside the notebook file; every table you see is produced when you run the cells.
"""),
    code("""
import json
from pathlib import Path

ROOT = Path.cwd()
if not (ROOT / "scripts").exists():
    ROOT = ROOT.parent
STATS_DIR = ROOT / "reports" / "stats"

RUN_SAMPLE = False
RUN_FULL = False
REGENERATE_REPORTS = False


def load_stats(mode):
    path = STATS_DIR / f"member3_{mode}_stats.json"
    if not path.exists():
        print(f"[{mode}] statistics file not found: {path}")
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def show_table(headers, rows):
    rows = [[f"{c:,}" if isinstance(c, int) and not isinstance(c, bool) else str(c) for c in r] for r in rows]
    widths = [max(len(str(h)), *(len(r[i]) for r in rows)) if rows else len(str(h)) for i, h in enumerate(headers)]
    print("  ".join(str(h).ljust(w) for h, w in zip(headers, widths)))
    print("  ".join("-" * w for w in widths))
    for r in rows:
        print("  ".join(c.ljust(w) for c, w in zip(r, widths)))


sample_stats = load_stats("sample")
full_stats = load_stats("full")
print("Project folder:", ROOT)
print("Sample statistics loaded:", sample_stats is not None)
print("Full statistics loaded:", full_stats is not None)
"""),
    md("""
## 1. Run overview
Each run records its mode, status, environment and timing. **Sample** results (about 10,000 rows per month) are a smoke test of the same
code; **Full** results cover every record of the four monthly datasets.
"""),
    code("""
for stats in (sample_stats, full_stats):
    if stats is None:
        continue
    print(stats["label"])
    print("status:", stats["status"], "| started:", stats["started_at"], "| elapsed seconds:", stats["elapsed_seconds"])
    env = stats.get("environment", {})
    print("python:", env.get("python"), "| pyspark:", env.get("pyspark"), "| java:", env.get("java"), "| cores:", env.get("cores"))
    show_table(["stage", "seconds"], list(stats.get("timings_seconds", {}).items()))
    print()
"""),
    md("""
## 2. Reading the data and tracking row counts
The four ZIP files are validated and extracted. Every CSV is read as text so that no value is changed by schema inference, and
`source_month` / `source_file` are added to each record. The row-count reconciliation shows where every record went:

`rows read - malformed - exact duplicates - hard-invalid = final clean rows`
"""),
    code("""
for stats in (sample_stats, full_stats):
    if stats is None:
        continue
    rc = stats["row_counts"]
    print(stats["label"])
    show_table(["step", "rows"], [
        ["rows read from CSV", rc["rows_read_from_csv"]],
        ["malformed records quarantined", rc["malformed_quarantined"]],
        ["exact duplicates removed", rc["exact_duplicates_removed"]],
        ["hard-invalid records quarantined", rc["hard_invalid_quarantined"]],
        ["final clean rows", rc["final_clean_rows"]],
        ["reconciliation balanced", rc["balanced"]],
    ])
    months = sorted(rc["rows_by_month_read"])
    show_table(["source month", "rows read", "final rows"],
               [[m, rc["rows_by_month_read"].get(m), rc["rows_by_month_final"].get(m)] for m in months])
    print()
"""),
    md("""
## 3. Schema standardisation and exact duplicates
Column names are discovered from the real headers. Columns that fill the same role under different names are mapped to one canonical
name, missing columns are padded with nulls, and columns that are empty in every month are dropped.

Only **exact duplicates** are removed: rows identical in *every* source column, compared globally after the four months are combined.
Rows that merely look similar are never removed.
"""),
    code("""
for stats in (sample_stats, full_stats):
    if stats is None:
        continue
    sc, du = stats["schema"], stats["duplicates"]
    print(stats["label"])
    show_table(["schema item", "value"], [
        ["source columns kept", sc["source_column_count"]],
        ["columns present in all months", sc["common_columns_count"]],
        ["columns renamed to a canonical name", len(sc["renamed_columns"])],
        ["empty columns dropped", ", ".join(sc["dropped_empty_columns"]) or "none"],
        ["unresolved column roles", ", ".join(sc["unresolved_roles"]) or "none"],
    ])
    show_table(["duplicate check", "value"], [
        ["rows before", du["rows_before"]], ["rows after", du["rows_after"]],
        ["rows removed", du["rows_removed"]], ["duplicate groups", du["duplicate_groups"]],
        ["scope", du["scope"]],
    ])
    print("type-casting failures:", stats["cast_failures"] or "none")
    print()
"""),
    md("""
## 4. Missing values by field applicability
A missing value is not automatically an error. Departure fields do not exist for cancelled flights, arrival fields do not exist for
cancelled or diverted flights, and delay-cause fields exist only for completed flights that arrived at least 15 minutes late.
The profile therefore separates **expected** missing values from **unexpected** ones. No values are imputed.
"""),
    code("""
for stats in (sample_stats, full_stats):
    if stats is None:
        continue
    print(stats["label"])
    groups = stats["missing_profile"]["applicability_groups"]
    show_table(["group", "column", "applicable rows", "missing when applicable", "expected missing", "present when not applicable"],
               [[g["group"], g["column"], g["applicable_rows"], g["missing_when_applicable"],
                 g["expected_missing_when_not_applicable"], g["present_when_not_applicable"]] for g in groups])
    print()
"""),
    md("""
## 5. Invalid and suspicious records
Two tiers are used so that nothing is deleted arbitrarily:

* **Hard rules** identify genuinely impossible or unusable records (for example a missing airport or an invalid cancelled flag). Such
  records are moved to a quarantine Parquet file, not discarded.
* **Suspicious rules** flag records that look odd but may be real (for example inconsistent delay flags). They stay in the clean data and are
  listed in `dq_suspicious_reasons`.

Cancelled flights, diverted flights and negative delays (early departures and arrivals) are valid and are preserved.
"""),
    code("""
for stats in (sample_stats, full_stats):
    if stats is None:
        continue
    iv = stats["invalid"]
    print(stats["label"])
    show_table(["hard rule", "records"], list(iv["hard_rule_counts"].items()))
    show_table(["suspicious rule (kept and flagged)", "records"], list(iv["suspicious_rule_counts"].items()))
    print("suspicious records kept:", iv["suspicious_rows_kept_and_flagged"])
    ex = stats["preservation_expected_in_clean_output"]
    show_table(["preserved record type", "rows"], [
        ["cancelled flights", ex["cancelled"]], ["diverted flights", ex["diverted"]],
        ["negative departure delays", ex["dep_neg"]], ["negative arrival delays", ex["arr_neg"]]])
    print()
"""),
    md("""
## 6. Outliers and derived features
Extreme delays can be real (storms, long ground holds), so they are **analysed, not deleted**. Delays outside three interquartile ranges
are only flagged (`dep_delay_outlier`, `arr_delay_outlier`).

Derived features include `flight_status`, `route`, `season`, `dep_time_of_day`, `distance_band`, `is_arr_delayed_15` and
`arr_delay_category` (Cancelled, Diverted, Unknown, Early, On Time, Minor Delay, Moderate Delay, Severe Delay).
"""),
    code("""
for stats in (sample_stats, full_stats):
    if stats is None:
        continue
    print(stats["label"])
    for role in ("dep_delay", "arr_delay"):
        o = stats["outliers"].get(role)
        if o:
            print(role, "| min:", o["min"], "| max:", o["max"], "| mean:", o["mean"], "| rows:", o["non_null_count"])
            show_table(["quantile", "minutes"], list(o["quantiles"].items()))
    v = stats["validation"]
    show_table(["flight status", "rows"], sorted(v["flight_status_distribution"].items()))
    show_table(["arrival delay category", "rows"], sorted(v["arr_delay_category_distribution"].items()))
    print("derived columns:", len(stats["derived_columns"]))
    print()
"""),
    md("""
## 7. Final validation
After the Parquet file is written it is read back and checked independently of the in-memory result: row count, no remaining hard-invalid
records, unique record hashes (no exact duplicates), cancelled and diverted flights preserved, negative and extreme delays preserved,
all four months present, derived features present, arrival-delay categories consistent, and the row-count reconciliation.
"""),
    code("""
for stats in (sample_stats, full_stats):
    if stats is None:
        continue
    v = stats["validation"]
    print(stats["label"])
    show_table(["check", "result"], [[c["check"], "PASS" if c["passed"] else "FAIL"] for c in v["checks"]])
    passed = sum(1 for c in v["checks"] if c["passed"])
    print(f"{passed} of {len(v['checks'])} checks passed | all passed: {v['all_passed']}")
    print()
"""),
    md("""
## 8. Cleaning decisions log
Every cleaning step records what was decided and the row counts before and after.
"""),
    code("""
for stats in (sample_stats, full_stats):
    if stats is None:
        continue
    print(stats["label"])
    show_table(["step", "decision", "rows before", "rows after"],
               [[d["step"], d["decision"], d["rows_before"], d["rows_after"]] for d in stats["cleaning_decisions"]])
    print()
"""),
    md("""
## 9. Output files
The cleaned dataset and quarantine files recorded by each run.
"""),
    code("""
for stats in (sample_stats, full_stats):
    if stats is None:
        continue
    print(stats["label"])
    show_table(["output", "path"], list(stats["outputs"].items()))
    print()
"""),
    md("""
## 10. Optional: run the pipeline again (disabled by default)
The cell below does nothing unless a flag in the setup cell is set to `True`. Running **Full** mode processes all four months and
takes a few minutes. Re-running **overwrites** the Parquet outputs and statistics of that mode. Reviewing the results above does not
require this step.
"""),
    code("""
if RUN_SAMPLE or RUN_FULL:
    import sys
    sys.path.insert(0, str(ROOT / "scripts"))
    import member3_pipeline as m3
    if RUN_SAMPLE:
        sample_stats = m3.run_pipeline(ROOT, "sample", sample_rows=10000)
        m3.print_summary(sample_stats)
    if RUN_FULL:
        full_stats = m3.run_pipeline(ROOT, "full")
        m3.print_summary(full_stats)
else:
    print("Pipeline execution is disabled. Set RUN_SAMPLE or RUN_FULL to True in the setup cell to run it.")
"""),
    code("""
if REGENERATE_REPORTS:
    import sys
    sys.path.insert(0, str(ROOT / "scripts"))
    import generate_member3_reports as reports
    reports.main(ROOT)
else:
    print("Report regeneration is disabled. Set REGENERATE_REPORTS to True in the setup cell to rebuild the Markdown reports.")
"""),
]


def build():
    nb = {"cells": CELLS,
          "metadata": {"kernelspec": {"display_name": "Python 3", "language": "python", "name": "python3"},
                       "language_info": {"name": "python", "version": "3.10"}},
          "nbformat": 4, "nbformat_minor": 5}
    out = ROOT / "notebooks" / "Member_3_Data_Cleaning_Preprocessing.ipynb"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(nb, indent=1), encoding="utf-8")
    print("Notebook written:", out)


if __name__ == "__main__":
    build()
