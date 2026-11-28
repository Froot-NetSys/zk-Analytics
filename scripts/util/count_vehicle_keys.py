#!/usr/bin/env python3
"""Count distinct keys in the bundled vehicle-emissions CSV.

Prints two counts:
  * pipeline key: the fields that encode_car_emission_key
    (data_source/src/event_sources.rs) packs into the 15-byte key, normalized
    the same way (engine size x10 rounded, first byte of fuel type). Model year
    is the event timestamp, not part of the key.
  * paper key: distinct (Model year, Model, Engine size (L), Transmission)
    tuples, the definition behind the paper's "9,727 unique keys".
"""
import csv
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
DEFAULT_CSV = os.path.join(
    ROOT, "testdata", "car_emission", "my2015-2024-fuel-consumption-ratings.csv")


def main(path):
    with open(path, encoding="utf-8-sig", newline="") as f:
        rows = [[c.strip() for c in r] for r in csv.reader(f)][1:]
    rows = [r for r in rows if r and r[0]]
    pipeline = {
        (r[1], r[2], r[3], round(float(r[4]) * 10), int(r[5]), r[6], r[7][:1])
        for r in rows
    }
    paper = {(r[0], r[2], r[4], r[6]) for r in rows}
    print(f"records={len(rows)}")
    print(f"pipeline_key_distinct={len(pipeline)}  "
          "(Make, Model, Vehicle class, Engine size, Cylinders, Transmission, Fuel type)")
    print(f"paper_key_distinct={len(paper)}  "
          "(Model year, Model, Engine size, Transmission)")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else DEFAULT_CSV)
