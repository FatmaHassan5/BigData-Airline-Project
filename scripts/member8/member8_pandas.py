import os
import glob
import time

import pandas as pd


# Input data directory
DATA_PATH = "data/processed/mapper_input_tsv"

# Output directory
OUTPUT_PATH = "results/member8"


# Start measuring Pandas execution time
pandas_start_time = time.time()

# Get all input files
input_files = glob.glob(f"{DATA_PATH}/part-*.csv")

# Read and combine all files
pandas_df = pd.concat(
    [
        pd.read_csv(
            file,
            sep="\t",
            header=None,
            names=["airline", "delayed_flag"]
        )
        for file in input_files
    ],
    ignore_index=True
)

print("Total Pandas records:", len(pandas_df))


# Group data by airline
pandas_result = pandas_df.groupby("airline").agg(
    completed_flights=("delayed_flag", "count"),
    delayed_flights=("delayed_flag", "sum")
).reset_index()


# Calculate delay percentage
pandas_result["delay_percentage"] = (
    pandas_result["delayed_flights"]
    / pandas_result["completed_flights"]
) * 100

# Round percentage to 2 decimal places
pandas_result["delay_percentage"] = pandas_result["delay_percentage"].round(2)



# Sort results by airline
pandas_result = pandas_result.sort_values("airline")

# Display Pandas results
print("\nPandas Results:")
print(pandas_result.to_string(index=False))

# Calculate execution time
pandas_execution_time = time.time() - pandas_start_time

print(f"\nPandas Execution Time: {pandas_execution_time:.2f} seconds")

# Create output directory if it does not exist
os.makedirs(OUTPUT_PATH, exist_ok=True)

# Save Pandas results to CSV
pandas_result.to_csv(
    f"{OUTPUT_PATH}/pandas_results.csv",
    index=False
)

print("\nPandas results saved successfully!")