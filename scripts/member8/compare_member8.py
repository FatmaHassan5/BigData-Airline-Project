import pandas as pd


# Results file paths
RDD_PATH = "results/member8/rdd_results.csv"
PANDAS_PATH = "results/member8/pandas_results.csv"


# Read both results
rdd_df = pd.read_csv(RDD_PATH)
pandas_df = pd.read_csv(PANDAS_PATH)


# Sort results by airline
rdd_df = rdd_df.sort_values("airline").reset_index(drop=True)
pandas_df = pandas_df.sort_values("airline").reset_index(drop=True)


# Compare RDD and Pandas results
try:
    pd.testing.assert_frame_equal(
        rdd_df,
        pandas_df,
        check_dtype=False,
        check_exact=False,
        rtol=0,
        atol=0.001
    )

    print("SUCCESS: RDD and Pandas results are identical!")

except AssertionError as error:
    print("ERROR: Results do not match!")
    print(error)


# Display summary
print("\nComparison Summary:")
print("RDD Airlines:", len(rdd_df))
print("Pandas Airlines:", len(pandas_df))

print("RDD Total Flights:", rdd_df["completed_flights"].sum())
print("Pandas Total Flights:", pandas_df["completed_flights"].sum())

print("RDD Total Delayed Flights:", rdd_df["delayed_flights"].sum())
print("Pandas Total Delayed Flights:", pandas_df["delayed_flights"].sum())