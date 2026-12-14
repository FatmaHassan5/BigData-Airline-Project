#!/usr/bin/env python3
"""Hadoop Streaming combiner for airline arrival-delay rates.

Input (sorted by airline):  airline<TAB>count,delayed
Output (same format):       airline<TAB>count,delayed
It pre-sums each mapper's records, so less data is shuffled to the reducer.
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
    for airline, records in groupby(parse(sys.stdin), key=lambda r: r[0]):
        total = 0
        delayed_total = 0
        for _, count, delayed in records:
            total += count
            delayed_total += delayed
        print(f"{airline}\t{total},{delayed_total}")


if __name__ == "__main__":
    main()
