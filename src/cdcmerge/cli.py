"""Command line: `cdcmerge demo`, `cdcmerge check`, `cdcmerge sql`."""

from __future__ import annotations

import argparse
import json
from importlib import resources

from .experiment import run_demo
from .report import format_report


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="cdcmerge", description="Idempotent CDC merge into SQLite")
    ap.add_argument("--events", type=int, default=6000)
    ap.add_argument("--seed", type=int, default=42)
    sub = ap.add_subparsers(dest="cmd", required=True)
    demo = sub.add_parser("demo", help="run every strategy and compare with the source")
    demo.add_argument("--json", action="store_true")
    sub.add_parser("check", help="exit 1 unless the full pipeline is exact, idempotent and crash-safe")
    sub.add_parser("sql", help="print the Snowflake streams + tasks + MERGE version")
    args = ap.parse_args(argv)

    if args.cmd == "sql":
        print(resources.files("cdcmerge").joinpath("snowflake.sql").read_text())
        return 0
    r = run_demo(args.events, args.seed)
    if args.cmd == "demo":
        if args.json:
            print(json.dumps(_headline(r), indent=2))
        else:
            print(format_report(r))
        return 0
    full = r.strategies[-1]
    problems = []
    if not full.diff.ok:
        problems.append(f"full pipeline has {full.diff.errors} wrong rows")
    if not r.rerun_same:
        problems.append("replaying batches changed the table")
    if not r.crash_recovered:
        problems.append("crash recovery changed the table")
    if not r.shuffled_same:
        problems.append("batch order changed the table")
    if r.safe_purge_resurrected:
        problems.append("safe tombstone purge resurrected rows")
    if problems:
        print("CDC check FAILED:\n  " + "\n  ".join(problems))
        return 1
    print(f"CDC check passed: {full.diff.matching} rows exact, idempotent, crash-safe, order-independent")
    return 0


def _headline(r) -> dict:
    return {
        "events": r.n_events,
        "disorder": r.disorder,
        "strategies": {s.name: {"correct": s.diff.matching, "errors": s.diff.errors} for s in r.strategies},
        "rerun_same": r.rerun_same,
        "crash_recovered": r.crash_recovered,
        "shuffled_same": r.shuffled_same,
    }


if __name__ == "__main__":
    raise SystemExit(main())
