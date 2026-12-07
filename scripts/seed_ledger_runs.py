"""Insert historical migration-run detail rows with explicit UTC timestamps.

The API only ever writes ``migration_runs`` rows stamped with "now", which
makes it impossible to build a multi-day ledger through HTTP alone.  This
drill helper inserts audit rows directly (like add_legacy_policy.py bypasses
the API for legacy storage) so the daily rollup can be exercised
deterministically.  It does not touch ``policies``.

Usage:
    python scripts/seed_ledger_runs.py 25 --day 2026-12-01 --db data/drain.db
    python scripts/seed_ledger_runs.py 40 --span-days 3
"""
from __future__ import annotations

import argparse
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app import db  # noqa: E402


def _stamp(day: str, hour: int, minute: int) -> str:
    dt = datetime.strptime(day, "%Y-%m-%d").replace(
        hour=hour, minute=minute % 60, tzinfo=timezone.utc
    )
    return dt.isoformat(timespec="seconds")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("count", type=int, help="number of run rows to insert")
    parser.add_argument("--day", default=None,
                        help="UTC day YYYY-MM-DD for every row (default: today UTC)")
    parser.add_argument("--span-days", type=int, default=1,
                        help="spread rows across this many UTC days ending at --day")
    parser.add_argument("--db", default=None)
    args = parser.parse_args()

    db.init_db(args.db)
    end_day = args.day or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    end = datetime.strptime(end_day, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    days = [
        (end - timedelta(days=args.span_days - 1 - i)).strftime("%Y-%m-%d")
        for i in range(args.span_days)
    ]

    inserted = 0
    with db.write_tx(args.db) as conn:
        for i in range(args.count):
            day = days[i % len(days)]
            stamp = _stamp(day, hour=(8 + i) % 14, minute=i)
            candidates = 1 + (i % 3)
            migrated = max(0, candidates - (1 if i % 5 == 0 else 0))
            conflicts = candidates - migrated
            conn.execute(
                "INSERT INTO migration_runs (kind, candidates, migrated, "
                "conflicts, remaining, finished_at) "
                "VALUES ('batch', ?, ?, ?, ?, ?)",
                (candidates, migrated, conflicts, 0, stamp),
            )
            inserted += 1

    print(f"inserted={inserted} migration_runs across days={days}")


if __name__ == "__main__":
    main()
