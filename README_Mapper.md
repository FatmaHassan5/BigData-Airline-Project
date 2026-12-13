# Hadoop Mapper: Setup and Local Test

This guide explains how to prepare the Mapper input and run `mapper.py` locally in PowerShell. These steps verify the Python Mapper; they do not run a Hadoop Streaming job.

## Project files

From the project root, the relevant files should be:

```text
scripts/
  mapper.py
  prepare_mapper_input.py
data/processed/
  flights_clean_full.parquet
```

Open PowerShell in the project root, for example:

```powershell
cd D:\download\BigData-Airline-Project-main\BigData-Airline-Project-main
```

The commands below assume that location. The preparation script needs PySpark and the cleaned Parquet file created earlier in the project.

## 1. Test the Mapper with a few rows

Create a tiny TSV input file:

```powershell
@"
Reporting_Airline`tis_arr_delayed_15
AA`tfalse
AA`ttrue
DL`tfalse
DL`ttrue
"@ | Set-Content -Encoding ascii .\mapper_test.tsv
```

Run the Mapper:

```powershell
Get-Content .\mapper_test.tsv | python .\scripts\mapper.py
```

Expected output (columns are separated by tabs):

```text
AA    1,0
AA    1,1
DL    1,0
DL    1,1
```

The Mapper should also report that it mapped 4 flights and skipped 1 header row. The summary is written to standard error, so it appears in the terminal separately from the key-value output.

## 2. Prepare the project data

Run this once if `data\processed\mapper_input_tsv` does not already exist:

```powershell
python .\scripts\prepare_mapper_input.py
```

The script reads `flights_clean_full.parquet`, keeps completed flights with a carrier and delay flag, then writes headerless, tab-separated part files to:

```text
data\processed\mapper_input_tsv\
```

The successful preparation produced 2,268,105 eligible flights, including 1,765,190 not delayed and 502,915 delayed by 15 minutes or more. It wrote eight data part files. Spark also creates `_SUCCESS` and `.crc` bookkeeping files; those are not input records.

Do not run the preparation script again while that output folder exists: it is configured to stop rather than overwrite existing output.

## 3. Run the Mapper on all prepared rows

This command reads all Spark part files and saves the Mapper output:

```powershell
Get-Content -Path .\data\processed\mapper_input_tsv\part-*.csv |
    python .\scripts\mapper.py > .\data\processed\mapper_test_output_full.txt
```

A successful run reports:

```text
mapper completed: 2268105 flights mapped; 0 header row(s) skipped
```

The output records have this shape:

```text
AIRLINE<TAB>1,DELAY_FLAG
```

For example, `AA<TAB>1,0` means one completed AA flight that was not delayed. `AA<TAB>1,1` means one completed AA flight delayed by at least 15 minutes. A Reducer can sum these values by airline.

### Windows PowerShell output encoding

In Windows PowerShell, `>` may save the redirected file as UTF-16. If a Python command later fails to read that file as UTF-8, the Mapper may still have completed successfully. For a file written with the command above, count its output rows with:

```powershell
python -c "from pathlib import Path; p=Path(r'data\processed\mapper_test_output_full.txt'); print(sum(1 for line in p.open(encoding='utf-16') if line.strip()))"
```

The expected count is `2268105`. The successful full-data run produced that count.

## What remains for Hadoop

The commands above validate the Mapper locally on Windows. To complete the Hadoop part of the project, coordinate with the Reducer teammate and run the Mapper and Reducer together using Hadoop Streaming with the input available in HDFS. Record the Hadoop command, output, and runtime for the project report. The local test output file is not a Hadoop execution log.

## What to commit to GitHub

Add this guide to the project repository root as `README_Mapper.md`, alongside the existing `README.md`. Commit the two Python source files under `scripts/`. Do not commit the generated multi-million-row output, the TSV part files, `.crc` files, or the test data output; keep those local or include only a small sample when the team needs one.
