"""Member 9 - rebuilds ALL comparison tables / figures / Excel from the fair benchmark.

Replaces compare_all_member9.py + member9_visuals.py. Same output file names as before, so report
references keep working, but every timing now comes from member9_fair_benchmark.py (median of warm runs,
cold end-to-end per fresh process).  Airline results (delay %) are unchanged: read from dataframe_results.csv.

Run from the project root, AFTER member9_fair_benchmark.py:
    python scripts/member9/member9_report_assets.py

Outputs (results/member9/):
    comparison_table.csv, correctness_check.csv, execution_time_comparison.png
    tables/final_comparison_table.csv, tables/airline_results_table.csv, tables/member9_results.xlsx
    figures/fig1 .. fig7  (fig8 -> use figures/fig9_fair_benchmark.png from the benchmark)
"""
import os
import re
from datetime import datetime

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

OUT = "results/member9"
FIG = f"{OUT}/figures"
TAB = f"{OUT}/tables"
COLS = ["airline", "completed_flights", "delayed_flights", "delay_percentage"]
os.makedirs(FIG, exist_ok=True)
os.makedirs(TAB, exist_ok=True)

needed = [f"{OUT}/fair_summary.csv", f"{OUT}/fair_cold_vs_warm.csv", f"{OUT}/fair_runs.csv",
          f"{OUT}/dataframe_results.csv"]
missing = [p for p in needed if not os.path.exists(p)]
if missing:
    raise SystemExit("Missing: " + ", ".join(missing) + "\nRun scripts/member9/member9_fair_benchmark.py first "
                     "(from the project root).")

summ = pd.read_csv(f"{OUT}/fair_summary.csv")
cw = pd.read_csv(f"{OUT}/fair_cold_vs_warm.csv", index_col=0)
runs = pd.read_csv(f"{OUT}/fair_runs.csv")
top = summ["input_percent"].max()
full = summ[summ["input_percent"] == top].set_index("framework")
N_ROWS = int(full["rows"].iloc[0])


# ---------------------------------------------------------------- MapReduce numbers from the Hadoop job logs
# Used when results/member9/mapreduce_times.csv (multi-run timing) does not exist.
MR_LOGS = {"MapReduce (no combiner)": "logs/hadoop_log.txt",
           "MapReduce (combiner)": "logs/hadoop_log_combiner.txt"}
MR_FALLBACK = "MapReduce (Hadoop Streaming)"   # label used for the airline-level correctness check


def read_log(path):
    for enc in ("utf-16", "utf-8", "cp1252"):
        try:
            text = open(path, encoding=enc).read()
            if "mapreduce.Job" in text:
                return text
        except Exception:
            continue
    return None


def parse_hadoop_log(path):
    """Job wall time (Running job -> completed) + job-level counters (the LAST occurrence = job total)."""
    if not os.path.exists(path):
        return None
    text = read_log(path)
    if not text:
        return None
    st = r"(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2},\d{3})"
    a = re.search(st + r" INFO mapreduce.Job: Running job", text)
    b = re.search(st + r" INFO mapreduce.Job: Job \S+ completed successfully", text)
    if not (a and b):
        return None
    fmt = "%Y-%m-%d %H:%M:%S,%f"
    out = {"job_seconds": round((datetime.strptime(b.group(1), fmt) - datetime.strptime(a.group(1), fmt))
                                .total_seconds(), 2)}
    for key, label in (("map_output_records", "Map output records"), ("combine_input_records", "Combine input records"),
                       ("combine_output_records", "Combine output records"),
                       ("reduce_input_records", "Reduce input records")):
        m = re.findall(label + r"=(\d+)", text)
        out[key] = int(m[-1]) if m else None
    return out


mr_logs = {name: parse_hadoop_log(path) for name, path in MR_LOGS.items()}
mr_logs = {k: v for k, v in mr_logs.items() if v}
mr_single_run = False
if not any(i.startswith("MapReduce") for i in cw.index) and mr_logs:
    for name, d in mr_logs.items():
        cw.loc[name] = {"warm_median_s": d["job_seconds"], "spark_startup_s": 0.0, "cold_first_run_s": 0.0,
                        "end_to_end_s": d["job_seconds"]}
    mr_single_run = True
    print("NOTE: no mapreduce_times.csv results -> MapReduce rows come from the Hadoop job logs "
          "(ONE run each, local mode): " + ", ".join(f"{k}={v['job_seconds']}s" for k, v in mr_logs.items()))

# Combiner effect table (counters straight from the Hadoop logs)
effect = pd.DataFrame([{
    "variant": k.replace("MapReduce ", "").strip("()"), "job_seconds": d["job_seconds"],
    "map_output_records": d["map_output_records"], "combine_input_records": d["combine_input_records"],
    "combine_output_records": d["combine_output_records"], "reduce_input_records": d["reduce_input_records"],
    "shuffle_reduction_pct": round(100 * (1 - d["reduce_input_records"] / d["map_output_records"]), 3)
    if d["map_output_records"] and d["reduce_input_records"] is not None else None,
} for k, d in mr_logs.items()])
if len(effect):
    effect.to_csv(f"{OUT}/mapreduce_combiner_effect.csv", index=False)
    print("\nCombiner effect (from Hadoop counters):\n", effect.to_string(index=False))

# ---------------------------------------------------------------- correctness of the airline-level outputs
def read_result(path):
    return pd.read_csv(path)[COLS].sort_values("airline").reset_index(drop=True) if os.path.exists(path) else None


def read_hadoop_output(path="reports/hadoop_output.txt"):
    if not os.path.exists(path):
        return None
    for enc in ("utf-16", "utf-8"):
        try:
            df = pd.read_csv(path, sep="\t", header=None, names=COLS, encoding=enc)
            return df.dropna().sort_values("airline").reset_index(drop=True)
        except Exception:
            continue
    return None


sources = {
    "Pandas": read_result("results/member8/pandas_results.csv"),
    "PySpark RDD": read_result("results/member8/rdd_results.csv"),
    "PySpark DataFrame": read_result(f"{OUT}/dataframe_results.csv"),
    "Spark SQL": read_result(f"{OUT}/sparksql_results.csv"),
    "MapReduce (no combiner)": read_hadoop_output("reports/hadoop_output.txt"),
    # optional: save the combiner job output as reports/hadoop_output_combiner.txt to verify it separately
    "MapReduce (combiner)": read_hadoop_output("reports/hadoop_output_combiner.txt"),
}
sources = {k: v for k, v in sources.items() if v is not None}
ref = sources.get("Pandas", sources["PySpark DataFrame"])
checks = []
for name, df in sources.items():
    try:
        pd.testing.assert_frame_equal(df, ref, check_dtype=False, check_exact=False, rtol=0, atol=0.001)
        ok, note = True, "identical to reference"
    except AssertionError as e:
        ok, note = False, str(e).splitlines()[0]
    checks.append({"framework": name, "records": int(df["completed_flights"].sum()),
                   "delayed": int(df["delayed_flights"].sum()), "matches_pandas": ok, "note": note})
checks = pd.DataFrame(checks)
checks.to_csv(f"{OUT}/correctness_check.csv", index=False)
print(checks.to_string(index=False))


def is_correct(fw):
    """Benchmark check (vs Pandas on the same subset) first, then the airline-level file check."""
    if fw in full.index and pd.notna(full.loc[fw, "correct"]):
        return bool(full.loc[fw, "correct"])
    row = checks[checks.framework == fw]
    if len(row):
        return bool(row["matches_pandas"].iloc[0])
    return None


# ---------------------------------------------------------------- framework tables
BASE_ORDER = ["Pandas", "Spark SQL", "PySpark DataFrame", "PySpark RDD",
              "MapReduce (no combiner)", "MapReduce (combiner)", MR_FALLBACK]
order = [f for f in BASE_ORDER if f in cw.index] + [f for f in cw.index if f not in BASE_ORDER]
cw = cw.loc[order]
PALETTE = {"Pandas": "#59A14F", "Spark SQL": "#4E79A7", "PySpark DataFrame": "#76B7B2", "PySpark RDD": "#F28E2B",
           "MapReduce (no combiner)": "#E15759", "MapReduce (combiner)": "#B07AA1", MR_FALLBACK: "#E15759"}
color = lambda fw: PALETTE.get(fw, "#9C755F")  # noqa: E731
is_mr = lambda fw: fw.startswith("MapReduce")  # noqa: E731
is_spark = lambda fw: fw.startswith(("PySpark", "Spark"))  # noqa: E731

qual = {
    "Pandas": ("Single machine (limited by RAM)", "Whole dataset in memory", "None", "None"),
    "Spark SQL": ("Cluster, horizontal", "Spills to disk when needed", "Catalyst optimiser", "Yes (lineage)"),
    "PySpark DataFrame": ("Cluster, horizontal", "Spills to disk when needed", "Catalyst optimiser", "Yes (lineage)"),
    "PySpark RDD": ("Cluster, horizontal", "Spills to disk when needed", "No (manual lambdas)", "Yes (lineage)"),
}
mr_qual = ("Cluster, horizontal", "Disk between every stage", "None", "Yes (task retry)")
note = {}
for fw in order:
    if fw == "Pandas":
        note[fw] = "Read + groupby, no Spark"
    elif is_spark(fw):
        note[fw] = "Warm = query only; end-to-end = session start-up + first run in a fresh process"
    elif fw in MR_LOGS and mr_single_run:
        note[fw] = "Job time from Hadoop log (local mode, 1 run; excludes `hadoop` client start-up)"
    else:
        note[fw] = "Wall-clock of the whole `hadoop jar` call (local mode); median of runs"

comparison = pd.DataFrame({
    "Framework": order,
    "Median warm time (s)": cw["warm_median_s"].round(3).values,
    "End-to-end time (s)": cw["end_to_end_s"].round(2).values,
    "Timing note": [note[f] for f in order],
    "Correct": [is_correct(f) for f in order],
}).sort_values("End-to-end time (s)").reset_index(drop=True)
comparison.to_csv(f"{OUT}/comparison_table.csv", index=False)

final = pd.DataFrame([{
    "Framework": fw,
    "Median warm time (s)": round(cw.loc[fw, "warm_median_s"], 3),
    "End-to-end time (s)": round(cw.loc[fw, "end_to_end_s"], 2),
    "Correct": is_correct(fw),
    "Scalability": (mr_qual if is_mr(fw) else qual.get(fw, ("-", "-", "-", "-")))[0],
    "Memory / disk": (mr_qual if is_mr(fw) else qual.get(fw, ("-", "-", "-", "-")))[1],
    "Optimiser": (mr_qual if is_mr(fw) else qual.get(fw, ("-", "-", "-", "-")))[2],
    "Fault tolerance": (mr_qual if is_mr(fw) else qual.get(fw, ("-", "-", "-", "-")))[3],
} for fw in order]).sort_values("End-to-end time (s)").reset_index(drop=True)
final.to_csv(f"{TAB}/final_comparison_table.csv", index=False)
print("\n", final[["Framework", "Median warm time (s)", "End-to-end time (s)", "Correct"]].to_string(index=False))

# ---------------------------------------------------------------- airline results (unchanged logic)
res = pd.read_csv(f"{OUT}/dataframe_results.csv").sort_values("airline").reset_index(drop=True)
res["on_time_flights"] = res["completed_flights"] - res["delayed_flights"]
overall = round(100 * res["delayed_flights"].sum() / res["completed_flights"].sum(), 2)
res["delay_percentage"] = (100 * res["delayed_flights"] / res["completed_flights"]).round(2)
res["rank_worst_to_best"] = res["delay_percentage"].rank(ascending=False, method="min").astype(int)
res["vs_overall_pp"] = (res["delay_percentage"] - overall).round(2)
res = res.sort_values("delay_percentage", ascending=False).reset_index(drop=True)
res.to_csv(f"{TAB}/airline_results_table.csv", index=False)

# ================================================================= FIGURES
# Fig 1: end-to-end = start-up + first run (fresh process)
fig, ax = plt.subplots(figsize=(10, 4.8))
labels = order[::-1]
for i, fw in enumerate(labels):
    st, e2e = cw.loc[fw, "spark_startup_s"], cw.loc[fw, "end_to_end_s"]
    if st > 0:
        ax.barh(i, st, color="#BAB0AC", edgecolor="white")
    ax.barh(i, e2e - st, left=st, color=color(fw), edgecolor="white")
    ax.text(e2e + max(cw["end_to_end_s"]) * 0.01, i, f"{e2e:.2f}s", va="center", fontsize=10)
ax.set_yticks(range(len(labels)))
ax.set_yticklabels(labels)
ax.set_xlabel("Seconds (linear scale)")
ax.set_title(f"End-to-end time of one fresh run on {N_ROWS:,} flights")
ax.legend(handles=[plt.Rectangle((0, 0), 1, 1, color="#BAB0AC", label="Spark session start-up"),
                   plt.Rectangle((0, 0), 1, 1, color="#4E79A7", label="First run (cold)")],
          loc="lower right", fontsize=9)
ax.set_xlim(0, cw["end_to_end_s"].max() * 1.15)
fig.tight_layout()
fig.savefig(f"{FIG}/fig1_end_to_end_time.png", dpi=160)
plt.close(fig)

# Fig 2: cold first run vs warm runs (100 % of data)
fig, ax = plt.subplots(figsize=(9, 4.8))
r100 = runs[runs["input_percent"] == top]
for fw in order:
    xs, ys = [], []
    if cw.loc[fw, "cold_first_run_s"] > 0:
        xs.append(0)
        ys.append(cw.loc[fw, "cold_first_run_s"])
    sub = r100[r100["framework"] == fw].sort_values("run")
    xs += sub["run"].tolist()
    ys += sub["seconds"].tolist()
    if xs:
        ax.plot(xs, ys, marker="o", linewidth=2, color=color(fw), label=fw)
nmax = int(r100["run"].max()) if len(r100) else 3
ax.set_xticks(range(0, nmax + 1))
ax.set_xticklabels(["cold\n(fresh process)"] + [f"warm {i}" for i in range(1, nmax + 1)])
ax.set_yscale("log")
ax.set_ylabel("Seconds (log scale)")
ax.set_title("Cold first run vs warm runs (the cold run pays JVM / worker warm-up)")
ax.grid(True, which="both", alpha=0.3)
ax.legend(fontsize=8)
fig.tight_layout()
fig.savefig(f"{FIG}/fig2_run_by_run.png", dpi=160)
plt.close(fig)

# Fig 3: speed-up vs MapReduce (end-to-end)
mr_rows = [f for f in order if is_mr(f)]
if mr_rows:
    base_name = mr_rows[0]
    base = cw.loc[base_name, "end_to_end_s"]
    speed = (base / cw["end_to_end_s"]).reindex(order[::-1])
    fig, ax = plt.subplots(figsize=(9, 4.5))
    bars = ax.barh(speed.index, speed.values, color=[color(k) for k in speed.index])
    for b, v in zip(bars, speed.values):
        ax.text(v + speed.max() * 0.01, b.get_y() + b.get_height() / 2, f"{v:.1f}x", va="center")
    ax.set_xlabel(f"Speed-up vs {base_name} (end-to-end time; higher = faster)")
    ax.set_title("How many times faster than MapReduce?")
    ax.set_xlim(0, speed.max() * 1.15)
    fig.tight_layout()
    fig.savefig(f"{FIG}/fig3_speedup_vs_mapreduce.png", dpi=160)
    plt.close(fig)

# Fig 4: delay % by airline
r = res.sort_values("delay_percentage")
fig, ax = plt.subplots(figsize=(9, 6))
cols = ["#E15759" if v > overall else "#59A14F" for v in r["delay_percentage"]]
bars = ax.barh(r["airline"], r["delay_percentage"], color=cols)
ax.axvline(overall, color="black", linestyle="--", linewidth=1)
ax.text(overall + 0.2, -0.9, f"Overall {overall}%", fontsize=9)
for b, v in zip(bars, r["delay_percentage"]):
    ax.text(v + 0.2, b.get_y() + b.get_height() / 2, f"{v:.2f}%", va="center", fontsize=9)
ax.set_xlabel("Flights delayed 15+ minutes (%)")
ax.set_title("Arrival delay rate by airline (identical in all approaches)")
ax.set_xlim(0, r["delay_percentage"].max() * 1.15)
fig.tight_layout()
fig.savefig(f"{FIG}/fig4_delay_rate_by_airline.png", dpi=160)
plt.close(fig)

# Fig 5: volume vs delay rate
fig, ax = plt.subplots(figsize=(9, 5.5))
ax.scatter(res["completed_flights"] / 1000, res["delay_percentage"], s=90, color="#4E79A7", zorder=3)
for _, row in res.iterrows():
    ax.annotate(row["airline"], (row["completed_flights"] / 1000, row["delay_percentage"]),
                textcoords="offset points", xytext=(6, 5), fontsize=9)
ax.axhline(overall, color="grey", linestyle="--", linewidth=1)
ax.set_xlabel("Completed flights (thousands)")
ax.set_ylabel("Delay rate (%)")
ax.set_title("Airline size vs delay rate")
ax.grid(alpha=0.3)
fig.tight_layout()
fig.savefig(f"{FIG}/fig5_volume_vs_delay.png", dpi=160)
plt.close(fig)

# Fig 6: scorecard picture
show = final[["Framework", "Median warm time (s)", "End-to-end time (s)", "Correct",
              "Scalability", "Optimiser", "Fault tolerance"]].copy()
show["Correct"] = show["Correct"].map({True: "Yes", False: "NO", None: "n/a"})
show = show.astype(str).replace("None", "-")
fig, ax = plt.subplots(figsize=(14, 3.6))
ax.axis("off")
tbl = ax.table(cellText=show.values, colLabels=show.columns, loc="center", cellLoc="center")
tbl.auto_set_font_size(False)
tbl.set_fontsize(9)
tbl.scale(1, 1.8)
tbl.auto_set_column_width(list(range(len(show.columns))))
for j in range(len(show.columns)):
    tbl[0, j].set_facecolor("#4E79A7")
    tbl[0, j].set_text_props(color="white", weight="bold")
ax.set_title("Framework comparison summary", pad=12, fontsize=12)
fig.tight_layout()
fig.savefig(f"{FIG}/fig6_comparison_scorecard.png", dpi=160, bbox_inches="tight")
plt.close(fig)

# Fig 7: airline results table picture
t = res[["airline", "completed_flights", "delayed_flights", "on_time_flights",
         "delay_percentage", "rank_worst_to_best", "vs_overall_pp"]].copy()
t.columns = ["Airline", "Completed", "Delayed", "On time", "Delay %", "Rank (1 = worst)", "vs overall (pp)"]
for c in ("Completed", "Delayed", "On time"):
    t[c] = t[c].map("{:,}".format)
fig, ax = plt.subplots(figsize=(10, 6))
ax.axis("off")
tbl = ax.table(cellText=t.astype(str).values, colLabels=t.columns, loc="center", cellLoc="center")
tbl.auto_set_font_size(False)
tbl.set_fontsize(10)
tbl.scale(1, 1.6)
for j in range(len(t.columns)):
    tbl[0, j].set_facecolor("#4E79A7")
    tbl[0, j].set_text_props(color="white", weight="bold")
ax.set_title(f"Airline results (same output from all approaches) - overall delay rate {overall}%", fontsize=12)
fig.tight_layout()
fig.savefig(f"{FIG}/fig7_airline_results_table.png", dpi=160, bbox_inches="tight")
plt.close(fig)

# execution_time_comparison.png: warm vs end-to-end, log scale
fig, ax = plt.subplots(figsize=(10, 5))
y = range(len(order))
h = 0.38
ax.barh([i - h / 2 for i in y], cw["warm_median_s"], h, color="#9D4EDD", label="Warm median (query only)")
ax.barh([i + h / 2 for i in y], cw["end_to_end_s"], h, color="#240046", label="End-to-end (fresh process)")
ax.set_yticks(list(y))
ax.set_yticklabels(order)
ax.invert_yaxis()
ax.set_xscale("log")
ax.set_xlim(cw["warm_median_s"].min() / 2, cw["end_to_end_s"].max() * 4)
ax.set_xlabel("Seconds (log scale)")
ax.set_title(f"Airline delay task on {N_ROWS:,} flights - execution time", weight="bold")
for i, (a, b) in enumerate(zip(cw["warm_median_s"], cw["end_to_end_s"])):
    ax.text(b * 1.12, i + h / 2, f"{b:.2f}s", va="center", fontsize=9)
ax.legend(loc="lower right", fontsize=9)
ax.grid(axis="x", alpha=0.3, which="both")
fig.tight_layout()
fig.savefig(f"{OUT}/execution_time_comparison.png", dpi=160)
plt.close(fig)

# Fig 10: effect of the combiner (shuffle volume and job time)
if len(effect) >= 1:
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11, 4.2))
    cols = ["#E15759" if v == "no combiner" else "#B07AA1" for v in effect["variant"]]
    ax1.bar(effect["variant"], effect["reduce_input_records"], color=cols)
    ax1.set_yscale("log")
    ax1.set_title("Records shuffled to the reducer (log)")
    for i, v in enumerate(effect["reduce_input_records"]):
        ax1.text(i, v * 1.15, f"{int(v):,}", ha="center", fontsize=10)
    ax2.bar(effect["variant"], effect["job_seconds"], color=cols)
    ax2.set_title("Job time (s), local mode, 1 run each")
    for i, v in enumerate(effect["job_seconds"]):
        ax2.text(i, v + 0.3, f"{v:.2f}s", ha="center", fontsize=10)
    ax2.set_ylim(0, effect["job_seconds"].max() * 1.2)
    fig.tight_layout()
    fig.savefig(f"{FIG}/fig10_combiner_effect.png", dpi=160)
    plt.close(fig)

# ---------------------------------------------------------------- Excel workbook
run_list = (r100.groupby("framework")["seconds"].apply(lambda s: " / ".join(map(str, s))).reindex(order)
            .reset_index().rename(columns={"framework": "Framework", "seconds": "Warm runs (s)"}))
with pd.ExcelWriter(f"{TAB}/member9_results.xlsx", engine="openpyxl") as xw:
    final.to_excel(xw, sheet_name="Framework comparison", index=False)
    res.to_excel(xw, sheet_name="Airline results", index=False)
    run_list.to_excel(xw, sheet_name="Run times", index=False)
    cw.reset_index().rename(columns={"index": "framework"}).round(3).to_excel(xw, sheet_name="Cold vs warm", index=False)
    pd.read_csv(f"{OUT}/fair_scalability_table.csv").to_excel(xw, sheet_name="Scalability (median s)", index=False)
    if len(effect):
        effect.to_excel(xw, sheet_name="Combiner effect", index=False)
    for ws in xw.book.worksheets:
        for col in ws.columns:
            ws.column_dimensions[col[0].column_letter].width = max(len(str(c.value or "")) for c in col) + 3

print("\nOverall delay rate:", overall, "%")
if mr_single_run:
    print("REMINDER: MapReduce rows = ONE job each from the Hadoop logs (local mode); say so in the Limitations.")
print("Figures ->", FIG)
print("Tables  ->", TAB)
