
import csv
import os
import time

from pyspark.sql import SparkSession, functions as F

DATA_PATH = "data/processed/mapper_input_tsv"
OUTPUT_PATH = "results/member9"
RUNS = 4  # same number of runs as the Member 8 benchmark
SCHEMA = "airline STRING, delayed_flag INT"
COLUMNS = ["airline", "completed_flights", "delayed_flights", "delay_percentage"]

os.makedirs(OUTPUT_PATH, exist_ok=True)

# Spark startup is measured separately so the comparison with Pandas is honest.
startup_start = time.time()
spark = (
    SparkSession.builder.appName("Airline Delay Analysis - DataFrame")
    .master("local[*]")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
startup_seconds = time.time() - startup_start


def read_input():
    return spark.read.csv(f"{DATA_PATH}/part-*.csv", sep="\t", header=False, schema=SCHEMA)


def run_dataframe():
    df = read_input()
    result = (
        df.groupBy("airline")
        .agg(
            F.count("*").alias("completed_flights"),
            F.sum("delayed_flag").alias("delayed_flights"),
        )
        .withColumn(
            "delay_percentage",
            F.round(F.col("delayed_flights") / F.col("completed_flights") * 100, 2),
        )
        .orderBy("airline")
    )
    return result.collect()  # action: forces the whole job to run


def run_sql():
    read_input().createOrReplaceTempView("flights")
    result = spark.sql(
        """
        SELECT airline,
               COUNT(*)                                        AS completed_flights,
               SUM(delayed_flag)                               AS delayed_flights,
               ROUND(SUM(delayed_flag) * 100.0 / COUNT(*), 2)  AS delay_percentage
        FROM flights
        GROUP BY airline
        ORDER BY airline
        """
    )
    return result.collect()


def save(rows, name):
    with open(f"{OUTPUT_PATH}/{name}", "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(COLUMNS)
        for r in rows:
            writer.writerow([r["airline"], r["completed_flights"], r["delayed_flights"], r["delay_percentage"]])


def timed(fn):
    times, rows = [], None
    for _ in range(RUNS):
        t = time.time()
        rows = fn()
        times.append(round(time.time() - t, 2))
    return times, rows


df_times, df_rows = timed(run_dataframe)
sql_times, sql_rows = timed(run_sql)

print("Total records:", sum(r["completed_flights"] for r in df_rows))
print("\nPySpark DataFrame Results:")
for r in df_rows:
    print(r["airline"], "Completed:", r["completed_flights"], "Delayed:", r["delayed_flights"],
          "Delay %:", f"{r['delay_percentage']:.2f}%")

print(f"\nSpark startup: {startup_seconds:.2f} s")
print("DataFrame runs (s):", df_times, "avg:", round(sum(df_times) / RUNS, 2))
print("Spark SQL runs (s):", sql_times, "avg:", round(sum(sql_times) / RUNS, 2))

save(df_rows, "dataframe_results.csv")
save(sql_rows, "sparksql_results.csv")

with open(f"{OUTPUT_PATH}/dataframe_benchmark.csv", "w", newline="") as f:
    writer = csv.writer(f)
    writer.writerow(["framework"] + [f"run_{i + 1}_seconds" for i in range(RUNS)]
                    + ["average_seconds", "spark_startup_seconds"])
    for name, times in (("PySpark DataFrame", df_times), ("Spark SQL", sql_times)):
        writer.writerow([name] + times + [round(sum(times) / RUNS, 2), round(startup_seconds, 2)])

print("\nResults and benchmark saved to", OUTPUT_PATH)
spark.stop()