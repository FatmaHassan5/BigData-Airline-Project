"""Command-line runner for the Member 3 pipeline.

Examples (from the project root, in the VS Code terminal):
    python scripts\run_member3.py --mode sample
    python scripts\run_member3.py --mode full
    python scripts\run_member3.py --mode both
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import generate_member3_reports as reports  # noqa: E402
import member3_pipeline as m3  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent


def main():
    p = argparse.ArgumentParser(description="Member 3 - Data Cleaning & Preprocessing (PySpark)")
    p.add_argument("--mode", choices=["sample", "full", "both"], default="sample")
    p.add_argument("--sample-rows", type=int, default=10000, help="rows per month in sample mode")
    p.add_argument("--driver-memory", default="6g", help="Spark driver memory, e.g. 6g (machine has 16 GB)")
    p.add_argument("--shuffle-partitions", type=int, default=48)
    p.add_argument("--force-extract", action="store_true", help="re-extract the ZIP files even if CSVs exist")
    p.add_argument("--no-reports", action="store_true", help="do not regenerate the Markdown reports")
    a = p.parse_args()
    modes = ["sample", "full"] if a.mode == "both" else [a.mode]
    exit_code = 0
    for mode in modes:
        stats = m3.run_pipeline(ROOT, mode, sample_rows=a.sample_rows, driver_memory=a.driver_memory,
                                shuffle_partitions=a.shuffle_partitions, force_extract=a.force_extract)
        m3.print_summary(stats)
        if stats["status"] != "completed":
            exit_code = 1
    if not a.no_reports:
        reports.main(ROOT)
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
