"""Prepare the completed-flight TSV input consumed by scripts/mapper.py.

Run this from the project root:
    python scripts/prepare_mapper_input.py

It reads the existing Member 3 full-clean Parquet, keeps completed flights,
and writes a headerless TSV directory with two columns:
    Reporting_Airline<TAB>is_arr_delayed_15
"""
from pathlib import Path

from pyspark.sql import SparkSession, functions as F


PROJECT_ROOT = Path(__file__).resolve().parents[1]
INPUT_PATH = PROJECT_ROOT / "data" / "processed" / "flights_clean_full.parquet"
OUTPUT_PATH = PROJECT_ROOT / "data" / "processed" / "mapper_input_tsv"


def main() -> None:
    if not INPUT_PATH.exists():
        raise FileNotFoundError(f"Cleaned Parquet was not found: {INPUT_PATH}")
    if OUTPUT_PATH.exists():
        raise FileExistsError(
            f"Output already exists: {OUTPUT_PATH}. Rename or remove it after checking its contents, then retry."
        )

    spark = (
        SparkSession.builder.master("local[*]")
        .appName("PrepareMapperInput")
        .config("spark.sql.ansi.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    try:
        cleaned = spark.read.parquet(INPUT_PATH.as_posix())
        mapper_input = (
            cleaned.filter(
                (F.col("flight_status") == "Completed")
                & F.col("Reporting_Airline").isNotNull()
                & (F.length(F.trim(F.col("Reporting_Airline"))) > 0)
                & F.col("is_arr_delayed_15").isNotNull()
            )
            .select(
                F.upper(F.trim(F.col("Reporting_Airline"))).alias("airline"),
                F.col("is_arr_delayed_15").cast("int").alias("delayed_flag"),
            )
        )

        total = mapper_input.count()
        print(f"Eligible completed flights: {total:,}")
        print("Expected from the existing full Member 4 output: 2,268,105")
        print("Delay flag counts (0 = not delayed; 1 = delayed 15+ minutes):")
        mapper_input.groupBy("delayed_flag").count().orderBy("delayed_flag").show()
        print("Sample rows:")
        mapper_input.show(10, truncate=False)

        (
            mapper_input.write.mode("errorifexists")
            .option("sep", "\t")
            .option("header", "false")
            .csv(OUTPUT_PATH.as_posix())
        )
        print(f"Mapper input written as TSV part files in: {OUTPUT_PATH}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()