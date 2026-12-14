"""Member 9 - fair benchmark: Pandas vs PySpark RDD vs PySpark DataFrame vs Spark SQL (+ MapReduce if timed).

Protocol (identical for every framework, documented in the report):
  * same input  : data/processed/mapper_input_tsv/part-*.csv  (airline <TAB> delayed_flag)
  * same task   : completed flights + delayed flights per airline
  * same Spark  : local[*], spark.sql.shuffle.partitions=8, python worker reuse on
  * per size    : 1 untimed warm-up + RUNS timed runs  ->  report MEDIAN (and min/max), not the mean
  * cold run    : each framework is run ONCE on 100 % of the data in its OWN fresh Python process
                  (Spark: session startup + first job), so the order of frameworks cannot bias it
  * end-to-end  : startup + first run of that fresh process (what a user of a single script pays)
  * correctness : every result is compared with the Pandas result of the SAME subset
  * MapReduce   : read from results/member9/mapreduce_times.csv (run_mapreduce_scalability.ps1)
Run from the project root:  python scripts/member9/member9_fair_benchmark.py
"""
import glob
import json
import os
import statistics
import subprocess
import sys
import time

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
from pyspark.sql import SparkSession, functions as F

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

DATA_PATH = "data/processed/mapper_input_tsv"
OUT = "results/member9"
RUNS = 5
FRACTIONS = (0.25, 0.50, 0.75, 1.00)
SCHEMA = "airline STRING, delayed_flag INT"
os.makedirs(f"{OUT}/figures", exist_ok=True)

files = sorted(f.replace("\\", "/") for f in glob.glob(f"{DATA_PATH}/part-*.csv"))
if not files:
    raise SystemExit(f"No part-*.csv in {DATA_PATH}. Run from the project root.")
steps = sorted({max(1, round(len(files) * f)) for f in FRACTIONS})

def make_spark():
    sp = (SparkSession.builder.appName("Airline Delay - Fair benchmark").master("local[*]")
          .config("spark.sql.shuffle.partitions", "8")
          .config("spark.python.worker.reuse", "true").getOrCreate())
    sp.sparkContext.setLogLevel("ERROR")
    return sp


COLD_ONE = sys.argv[sys.argv.index("--cold-one") + 1] if "--cold-one" in sys.argv else None
t = time.perf_counter()
spark = None if COLD_ONE == "Pandas" else make_spark()
sc = spark.sparkContext if spark else None
STARTUP = round(time.perf_counter() - t, 2)
if not COLD_ONE:
    print(f"Spark startup: {STARTUP} s | part files: {len(files)} | steps: {steps} | runs per cell: {RUNS}")


def to_dict(rows):
    return {a: (int(c), int(d)) for a, c, d in rows}


def run_pandas(subset):
    df = pd.concat([pd.read_csv(f, sep="\t", header=None, names=["airline", "delayed_flag"]) for f in subset],
                   ignore_index=True)
    g = df.groupby("airline").agg(c=("delayed_flag", "count"), d=("delayed_flag", "sum")).reset_index()
    return to_dict(zip(g["airline"], g["c"], g["d"]))


def run_rdd(subset):
    def parse(line):
        a, d = line.split("\t")
        return a, (1, int(d))
    agg = sc.textFile(",".join(subset)).map(parse).reduceByKey(lambda x, y: (x[0] + y[0], x[1] + y[1])).collect()
    return to_dict((a, v[0], v[1]) for a, v in agg)


def run_dataframe(subset):
    df = spark.read.csv(subset, sep="\t", header=False, schema=SCHEMA)
    rows = df.groupBy("airline").agg(F.count("*").alias("c"), F.sum("delayed_flag").alias("d")).collect()
    return to_dict((r["airline"], r["c"], r["d"]) for r in rows)


def run_sql(subset):
    spark.read.csv(subset, sep="\t", header=False, schema=SCHEMA).createOrReplaceTempView("flights")
    rows = spark.sql("SELECT airline, COUNT(*) c, SUM(delayed_flag) d FROM flights GROUP BY airline").collect()
    return to_dict((r["airline"], r["c"], r["d"]) for r in rows)


FRAMEWORKS = {"Pandas": run_pandas, "PySpark RDD": run_rdd,
              "PySpark DataFrame": run_dataframe, "Spark SQL": run_sql}


def timed(fn, subset):
    t0 = time.perf_counter()
    res = fn(subset)
    return round(time.perf_counter() - t0, 3), res


if COLD_ONE:                                   # child process: one framework, one cold run, print JSON, exit
    try:
        sec, _ = timed(FRAMEWORKS[COLD_ONE], files[:steps[-1]])
        print("COLDJSON " + json.dumps({"startup": STARTUP if spark else 0.0, "first_run": sec}))
    finally:
        if spark:
            spark.stop()
    raise SystemExit(0)

try:
    # ---------- cold: one fresh process per framework (order-independent) ----------
    cold = {}
    for name in FRAMEWORKS:
        out = subprocess.run([sys.executable, os.path.abspath(__file__), "--cold-one", name],
                             capture_output=True, text=True)
        line = [l for l in out.stdout.splitlines() if l.startswith("COLDJSON ")]
        if not line:
            print(f"COLD {name}: FAILED\n{out.stderr[-500:]}")
            continue
        cold[name] = json.loads(line[-1][9:])
        print(f"COLD {name:18s} startup={cold[name]['startup']} s  first_run={cold[name]['first_run']} s")

    # ---------- warm runs per input size ----------
    runs, refs, rows_at = [], {}, {}
    for k in steps:
        subset = files[:k]
        pct = round(100 * k / len(files))
        refs[pct] = run_pandas(subset)
        rows_at[pct] = sum(c for c, _ in refs[pct].values())
        print(f"\n--- {pct}% ({k} files, {rows_at[pct]:,} rows) ---")
        for name, fn in FRAMEWORKS.items():
            fn(subset)                                   # untimed warm-up for THIS subset
            secs = []
            for i in range(1, RUNS + 1):
                sec, res = timed(fn, subset)
                secs.append(sec)
                runs.append({"input_percent": pct, "rows": rows_at[pct], "framework": name, "run": i,
                             "seconds": sec, "correct": res == refs[pct]})
            print(f"{name:18s} median={statistics.median(secs):.3f}s min={min(secs):.3f} max={max(secs):.3f}")

    # ---------- MapReduce (optional, timed by the PowerShell script) ----------
    mr_path = f"{OUT}/mapreduce_times.csv"
    if os.path.exists(mr_path):
        mr = pd.read_csv(mr_path)
        for _, r in mr.iterrows():
            pct, var = int(r["input_percent"]), r["variant"]
            outf = f"{OUT}/mr_output_{pct}_{var}.txt"
            ok = None
            if os.path.exists(outf) and pct in refs:
                got = pd.read_csv(outf, sep="\t", header=None, names=["a", "c", "d", "p"]).dropna()
                ok = {a: (int(c), int(d)) for a, c, d in zip(got.a, got.c, got.d)} == refs[pct]
            runs.append({"input_percent": pct, "rows": rows_at.get(pct), "run": int(r["run"]),
                         "framework": f"MapReduce ({var.replace('_', ' ')})", "seconds": float(r["seconds"]),
                         "correct": ok})
    else:
        print("\n(no mapreduce_times.csv - run run_mapreduce_scalability.ps1 to add MapReduce)")

    df = pd.DataFrame(runs)
    df.to_csv(f"{OUT}/fair_runs.csv", index=False)
    summ = (df.groupby(["input_percent", "rows", "framework"])
            .agg(median_s=("seconds", "median"), mean_s=("seconds", "mean"), std_s=("seconds", "std"),
                 min_s=("seconds", "min"), max_s=("seconds", "max"),
                 correct=("correct", lambda s: bool(s.dropna().all()) if s.notna().any() else None))
            .round(3).reset_index())
    summ.to_csv(f"{OUT}/fair_summary.csv", index=False)
    pivot = summ.pivot(index="input_percent", columns="framework", values="median_s")
    pivot.to_csv(f"{OUT}/fair_scalability_table.csv")
    print("\nMedian seconds per input size:\n", pivot.to_string())

    # ---------- cold vs warm vs end-to-end at 100 % ----------
    full = summ[summ.input_percent == 100].set_index("framework")
    cw = pd.DataFrame({"warm_median_s": full["median_s"]})
    cw["spark_startup_s"] = pd.Series({k: v["startup"] for k, v in cold.items()})
    cw["cold_first_run_s"] = pd.Series({k: v["first_run"] for k, v in cold.items()})
    cw["end_to_end_s"] = (cw["spark_startup_s"] + cw["cold_first_run_s"]).round(2)
    mr_rows = cw.index.str.startswith("MapReduce")   # whole `hadoop jar` wall-clock already includes JVM start-up
    cw.loc[mr_rows, "end_to_end_s"] = cw.loc[mr_rows, "warm_median_s"]
    cw[["spark_startup_s", "cold_first_run_s"]] = cw[["spark_startup_s", "cold_first_run_s"]].fillna(0.0)
    cw.round(3).to_csv(f"{OUT}/fair_cold_vs_warm.csv")
    print("\nCold vs warm vs end-to-end @100%:\n", cw.round(3).to_string())

    # ---------- figure ----------
    pal = ["#C77DFF", "#5A189A", "#9D4EDD", "#240046", "#E0AAFF", "#7B2CBF"]
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14, 5))
    for i, fw in enumerate(sorted(summ.framework.unique())):
        s = summ[summ.framework == fw].sort_values("rows")
        ax1.errorbar(s["rows"] / 1e6, s["median_s"], yerr=[s["median_s"] - s["min_s"], s["max_s"] - s["median_s"]],
                     marker="o", capsize=3, linewidth=2, color=pal[i % len(pal)], label=fw)
    ax1.set_yscale("log"); ax1.set_xlabel("Input size (millions of rows)"); ax1.set_ylabel("Median time (s, log)")
    ax1.set_title("Scalability (median, bars = min-max)", weight="bold"); ax1.grid(alpha=.3); ax1.legend(fontsize=8, ncol=3, loc="upper center", bbox_to_anchor=(0.5, -0.15))
    x = range(len(cw)); w = 0.38
    ax2.bar([i - w / 2 for i in x], cw["warm_median_s"], w, label="Warm (query only)", color="#9D4EDD")
    ax2.bar([i + w / 2 for i in x], cw["end_to_end_s"], w, label="End-to-end (fresh process: startup + 1st run)", color="#240046")
    ax2.set_xticks(list(x)); ax2.set_xticklabels(cw.index, rotation=25, ha="right", fontsize=8)
    ax2.set_yscale("log"); ax2.set_ylabel("Seconds (log)"); ax2.set_title("100 % of data: warm vs end-to-end", weight="bold")
    ax2.set_ylim(top=cw["end_to_end_s"].max() * 12); ax2.legend(loc="upper left", fontsize=8); ax2.grid(axis="y", alpha=.3)
    fig.tight_layout(); fig.savefig(f"{OUT}/figures/fig9_fair_benchmark.png", dpi=160, bbox_inches="tight")
    print(f"\nSaved fair_* tables and figures/fig9_fair_benchmark.png to {OUT}")
finally:
    spark.stop()
