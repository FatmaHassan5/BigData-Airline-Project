#!/usr/bin/env python3
"""Hadoop Streaming reducer for airline arrival-delay rates.

Input (from mapper.py, sorted by airline):  airline<TAB>1,delayed_flag
Output: airline<TAB>completed_flights<TAB>delayed_flights<TAB>delay_percentage
"""

import sys
from itertools import groupby


def parse(stream):
    """Yield (airline, flight_count, delayed_count) from mapper lines."""
    for line in stream:
        line = line.strip()
        if not line:
            continue
        airline, values = line.split("\t")
        count, delayed = values.split(",")
        yield airline, int(count), int(delayed)


def main():
    # groupby works because Hadoop sorts mapper output by key.
    for airline, records in groupby(parse(sys.stdin), key=lambda r: r[0]):
        total = 0
        delayed_total = 0
        for _, count, delayed in records:
            total += count
            delayed_total += delayed
        percentage = 100 * delayed_total / total
        print(f"{airline}\t{total}\t{delayed_total}\t{percentage:.2f}")


if __name__ == "__main__":
    main()
