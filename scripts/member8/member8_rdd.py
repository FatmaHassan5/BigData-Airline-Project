
import csv
import os
import time

from pyspark.sql import SparkSession


# Input data directory
DATA_PATH = "data/processed/mapper_input_tsv"

# Output directory
OUTPUT_PATH = "results/member8"


# Start measuring total execution time
start_time = time.time()

# Create Spark Session
spark = (
    SparkSession.builder
    .appName("Airline Delay Analysis - RDD")
    .master("local[*]")
    .getOrCreate()
)

sc = spark.sparkContext

# Read all input files as an RDD
raw_rdd = sc.textFile(f"{DATA_PATH}/part-*.csv")

# Extract airline and delayed flag from each row
parsed_rdd = raw_rdd.map(
    lambda line: (line.split("\t")[0], int(line.split("\t")[1]))
)

# Prepare (airline, (total_flights, delayed_flights))
count_rdd = parsed_rdd.map(
    lambda row: (row[0], (1, row[1]))
)

# Aggregate total and delayed flights for each airline
aggregated_rdd = count_rdd.reduceByKey(
    lambda a, b: (a[0] + b[0], a[1] + b[1])
)

# Calculate delay percentage for each airline
result_rdd = aggregated_rdd.mapValues(
    lambda counts: (
        counts[0],
        counts[1],
        round((counts[1] / counts[0]) * 100, 2)
    )
)

# Collect and display RDD results
rdd_results = result_rdd.collect()

# Calculate total input records
total_records = sum(counts[0] for _, counts in rdd_results)

print("Total input records:", total_records)

print("\nPySpark RDD Results:")
for airline, counts in sorted(rdd_results):
    print(
        airline,
        "Completed:", counts[0],
        "Delayed:", counts[1],
        "Delay %:", f"{counts[2]:.2f}%"
    )

# Calculate RDD execution time
rdd_execution_time = time.time() - start_time

print(f"\nRDD Execution Time: {rdd_execution_time:.2f} seconds")

# Create output directory if it does not exist
os.makedirs(OUTPUT_PATH, exist_ok=True)

# Save RDD results to CSV
with open(f"{OUTPUT_PATH}/rdd_results.csv", "w", newline="") as file:
    writer = csv.writer(file)

    writer.writerow([
        "airline",
        "completed_flights",
        "delayed_flights",
        "delay_percentage"
    ])

    for airline, counts in sorted(rdd_results):
        writer.writerow([
            airline,
            counts[0],
            counts[1],
            counts[2]
        ])

print("\nRDD results saved successfully!")

# Stop Spark session
spark.stop()
