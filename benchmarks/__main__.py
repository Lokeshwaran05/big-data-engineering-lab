"""Run benchmarks: python -m benchmarks files --sizes 1m,10m"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from benchmarks import api, batch, streaming
from benchmarks.results import Results
from connectors.spark import add_packages

_UNITS = {"k": 1_000, "m": 1_000_000, "b": 1_000_000_000}


def sizes(text: str) -> list[int]:
    """Turn '10k,1m,1b' into numbers."""
    numbers = []
    for part in text.lower().split(","):
        unit = _UNITS.get(part[-1:], 1)
        numbers.append(int(part.rstrip("kmb")) * unit)
    if min(numbers) < 1:
        raise ValueError("sizes must be positive")
    return numbers


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m benchmarks", description=__doc__)
    parser.add_argument(
        "test", choices=["files", "postgres", "api", "rest", "backlog", "steady", "report"]
    )
    parser.add_argument(
        "--sizes", type=sizes, default=[1_000_000], help="Records, or events a second for steady."
    )
    parser.add_argument(
        "--only",
        type=lambda text: tuple(text.split(",")),
        default=("group", "join", "sort"),
        help="Queries of the files test, for example group,sort.",
    )
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--folder", type=Path, default=Path("data/benchmark"))
    parser.add_argument("--json", action="store_true", help="Print the medians as one JSON line.")
    args = parser.parse_args()

    if unknown := set(args.only) - {"group", "join", "sort"}:
        parser.error(f"unknown query: {', '.join(unknown)}")

    results = Results(args.folder / "results.duckdb", args.repeats)
    if args.test == "files":
        batch.files(results, args.sizes, args.folder, args.only)
    elif args.test == "postgres":
        add_packages("postgres")
        batch.postgres(results, args.sizes)
    elif args.test == "api":
        api.run(results, args.sizes)
    elif args.test == "rest":
        api.connector(results, args.sizes)
    elif args.test == "backlog":
        add_packages("kafka")
        streaming.backlog(results, args.sizes)
    elif args.test == "steady":
        add_packages("kafka")
        streaming.steady(results, args.sizes, args.folder)

    medians = results.medians(everything=args.test == "report")
    print()
    for row in medians:
        speed = f"{row['per_second']:>13,.0f}/s"
        size = f"{row['mb_per_second']:>7,.0f} MB/s" if row["mb_per_second"] else " " * 12
        name = f"{row['kind']:<10}{row['test']:<26}{row['records']:>14,} x{row['parallel']:<4}"
        print(
            f"{name}{row['seconds']:>9.2f} s {speed} {size} {row['disk_gb'] or 0:>7.1f} GB disk"
            f" {row['detail']}"
        )
    if args.json:
        columns = ["test", "records", "parallel", "seconds", "mb_per_second", "disk_gb", "detail"]
        rows = [[row[name] for name in columns] for row in medians]
        print("JSON " + json.dumps([[_short(value) for value in row] for row in rows]))


def _short(value: object) -> object:
    return round(value, 3) if isinstance(value, float) else value


if __name__ == "__main__":
    main()
