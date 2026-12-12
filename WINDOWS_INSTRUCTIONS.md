# Windows instructions (Windows 11, VS Code, Python 3.10.11, JDK 17, PySpark 3.5.5)

Nothing needs to be installed or upgraded.

This project already contains real Sample and Full results (`reports\stats\`, `reports\`, `logs\`, `data\processed\`).
**Reviewing those results does not require running anything heavy.** Re-running the pipeline is optional and overwrites the outputs of the mode you run.

## A. Review the existing results (no Spark, no re-run)

| What | How |
|---|---|
| Read the reports | Open `reports\Member_3_Data_Quality_Report.md`, `Member_3_Execution_Summary.md`, `Member_3_Cleaning_Methodology.md` |
| Raw statistics | `reports\stats\member3_full_stats.json` and `member3_sample_stats.json` |
| Run logs | `logs\` |
| Walk through the stages with tables | Open `notebooks\Member_3_Data_Cleaning_Preprocessing.ipynb` in VS Code, select your Python 3.10 kernel, and **Run All**. |

Running the notebook top to bottom only **loads and displays** the saved JSON statistics. It does not start Spark and does not run Sample or Full mode.
(If VS Code asks for `ipykernel`, accept the install prompt; it is only needed for notebooks.)

## B. Run the pipeline again (optional - overwrites that mode's outputs)

Run the `.bat` files from the extracted project folder (not from inside a ZIP). They return the Python exit code, so a failed run is reported as a failure.

Only needed if you change the input data or want to reproduce the results. The four ZIP files must be in `data\raw_zip\`:
`flights_2025_01.zip`, `flights_2025_04.zip`, `flights_2025_07.zip`, `flights_2025_11.zip`.

| Goal | Double-click | Terminal command (project folder) |
|---|---|---|
| Self-test on tiny synthetic data (writes to a temp folder, not to your results) | `run_selftest.bat` | `python scripts\member3_selftest.py` |
| Sample mode (~10,000 rows per month) | `run_sample.bat` | `python scripts\run_member3.py --mode sample` |
| Full mode (all rows) | `run_full.bat` | `python scripts\run_member3.py --mode full` |
| Self-test, then Sample, then Full; stops at the first failure and returns a non-zero exit code | `run_all.bat` | `run_all.bat` |

Each pipeline run extracts the ZIPs, writes Parquet to `data\processed\`, validates it, writes `reports\stats\member3_<mode>_stats.json`
and regenerates the three reports. Full mode took 110.29 seconds in the verified run on this project.

To re-run from the notebook instead, set `RUN_SAMPLE = True` and/or `RUN_FULL = True` in the setup cell (the first code cell), then run the cells.
`REGENERATE_REPORTS = True` in the same cell rebuilds the Markdown reports from the saved statistics.
These flags are `False` by default so that "Run All" never starts Spark, never runs the pipeline and never rewrites the reports.

## C. Rebuild the notebook (only if you edit the builder)
`python scripts\build_member3_notebook.py` regenerates the notebook without outputs.

## D. Windows and Parquet
Spark on Windows needs `winutils.exe` and `hadoop.dll` to write local Parquet. The runner uses `HADOOP_HOME` if set, otherwise it uses or downloads
the files in `tools\hadoop\bin\`.

## E. Memory
Default Spark driver memory is 6 GB (of 16 GB). If a re-run reports out-of-memory, close other programs and use
`python scripts\run_member3.py --mode full --driver-memory 8g`.
