#!/usr/bin/env python3
"""Hadoop Streaming mapper for airline arrival-delay rates.

Input: tab-separated rows with exactly two fields:
       Reporting_Airline<TAB>is_arr_delayed_15
Rows must represent completed flights only. An optional header row is accepted.

Output: airline<TAB>1,delayed_flag
where delayed_flag is 0 or 1. The reducer/combiner should sum both numbers
for each airline; delayed percentage = 100 * delayed_count / completed_count.
"""

import csv
import sys


HEADER_PAIRS = {
    ("reporting_airline", "is_arr_delayed_15"),
    ("airline", "delayed_flag"),
    ("carrier", "delayed"),
}


def parse_delay_flag(value: str) -> int:
    """Return a binary delay flag; reject values outside {0, 1}."""
    normalized = value.strip().casefold()
    if normalized in {"true", "false"}:
        return int(normalized == "true")

    number = float(normalized)
    if number not in (0.0, 1.0):
        raise ValueError("delay flag must be 0 or 1")
    return int(number)


def main() -> int:
    reader = csv.reader(sys.stdin, delimiter="\t", strict=True)
    mapped = 0
    headers = 0
    line_number = 0

    try:
        for fields in reader:
            line_number += 1

            # Ignore blank lines, which can appear at the end of exported files.
            if not fields or all(not field.strip() for field in fields):
                continue

            if len(fields) != 2:
                raise ValueError(f"expected 2 tab-separated fields, received {len(fields)}")

            airline = fields[0].strip().upper()
            raw_flag = fields[1].strip()
            header_pair = (airline.casefold(), raw_flag.casefold())
            if header_pair in HEADER_PAIRS:
                headers += 1
                continue

            if not airline:
                raise ValueError("airline code is empty")

            delayed_flag = parse_delay_flag(raw_flag)
            sys.stdout.write(f"{airline}\t1,{delayed_flag}\n")
            mapped += 1

    except (csv.Error, ValueError) as exc:
        sys.stderr.write(f"mapper input error on line {line_number}: {exc}\n")
        return 1

    sys.stderr.write(
        f"mapper completed: {mapped} flights mapped; {headers} header row(s) skipped\n"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())