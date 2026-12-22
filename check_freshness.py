"""Fail the job when bat.csv has stopped gaining sales.

    python check_freshness.py bat.csv --max-age-days 3

The scrape steps are allowed to fail so that one source cannot stop the other,
and bat.csv is uploaded again on every run, so its timestamp always looks new.
Between 25 November and 21 December 2026 that hid four weeks without a sale.
This looks at the newest sale date in the file instead. A failed scheduled run
is what makes GitHub send its notification.
"""
import argparse
import csv
import datetime as dt
import sys


def newest_sale(path):
    newest = None
    with open(path, newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            raw = (row.get("sale_date") or "").strip()
            for fmt in ("%m/%d/%y", "%m/%d/%Y"):
                try:
                    day = dt.datetime.strptime(raw, fmt).date()
                except ValueError:
                    continue
                newest = day if newest is None else max(newest, day)
                break
    return newest


def main(argv=None, today=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("csv")
    ap.add_argument("--max-age-days", type=int, default=3)
    a = ap.parse_args(argv)
    today = today or dt.datetime.now(dt.timezone.utc).date()
    day = newest_sale(a.csv)
    if day is None:
        print(f"::error::{a.csv} has no readable sale dates.")
        return 1
    age = (today - day).days
    print(f"Newest sale in {a.csv}: {day} ({age} days ago)")
    if age > a.max_age_days:
        print(f"::error::{a.csv} is stale: no sale since {day}, {age} days ago.")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
