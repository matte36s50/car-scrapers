#!/usr/bin/env python3
"""Add Bring a Trailer results from the canonical store to bat.csv.

    python refill_bat_from_store.py bat.csv --check   # report, write nothing
    python refill_bat_from_store.py bat.csv

bat_scraper.py has read nothing since 24 November 2026 (see check_freshness).
A second collector, the BidPrix finalizer, records Bring a Trailer results in
the canonical store. This copies over the ones bat.csv does not have. It reads
our own database and never contacts bringatrailer.com.

What a refilled row holds: address, sale date, sold or high bid, amount, views,
watchers, comments and year, as recorded, and refilled_from = "store".
  - bids: nearly always empty. The collector does not record them. Left empty,
    never estimated: the MII leaves out an input a row has no value for.
  - make and model: worked out from the address by bat_model_match, and left
    empty where the vote is not clear.

A listing already in bat.csv is never changed, so running twice adds nothing.
"""
import argparse
import collections
import csv
import datetime as dt
import json
import os
import statistics
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from zoneinfo import ZoneInfo

from bat_model_match import Matcher, slug_of, words

EASTERN = ZoneInfo("America/New_York")
SYMBOL = {"USD": "$", "EUR": "€", "GBP": "£"}
MARK = "refilled_from"
MODEL_SHARE = 0.7
MAKE_SHARE = 0.85


def fetch(since, until=None, days=3, page_size=1000, get=None):
    """Finished Bring a Trailer results from the store, a few days at a time.

    The database cancels any request that runs longer than 8 seconds. Reading by
    end date, for ended listings only, uses the index on ended_at and takes well
    under a second; without the status filter every request reads the whole table
    (16 seconds on 22 December 2026, when the first refill failed on it).
    """
    get = get or get_json
    cols = "url,raw_title,year,ended_at,outcome,price,current_bid,currency,bid_count,views,watchers,comments,raw:raw_payload->raw"
    start = dt.date.fromisoformat(since)
    until = until or dt.datetime.now(dt.timezone.utc).date() + dt.timedelta(days=1)
    rows = []
    while start < until:
        end, offset = min(start + dt.timedelta(days=days), until), 0
        while True:
            page = get([("select", cols), ("source_id", "eq.bat"), ("status", "eq.ended"),
                        ("ended_at", f"gte.{start}"), ("ended_at", f"lt.{end}"),
                        ("order", "ended_at.asc,id.asc"), ("limit", page_size), ("offset", offset)])
            if not page:  # the server may cap a page, so a short one is not the last
                break
            rows += page
            offset += len(page)
        start = end
    return rows


def get_json(params, tries=4):
    url = os.environ["SUPABASE_URL"].rstrip("/")
    key = os.environ["SUPABASE_SERVICE_ROLE_KEY"]
    req = urllib.request.Request(f"{url}/rest/v1/auction_listings_all?{urllib.parse.urlencode(params)}")
    req.add_header("apikey", key)
    req.add_header("Authorization", f"Bearer {key}")
    for attempt in range(1, tries + 1):
        try:
            with urllib.request.urlopen(req, timeout=60) as resp:
                return json.loads(resp.read().decode())
        except urllib.error.HTTPError as e:
            detail = e.read().decode(errors="replace")[:300]
            print(f"  store answered HTTP {e.code} (try {attempt} of {tries}): {detail}")
            if e.code < 500 or attempt == tries:
                raise
        except (urllib.error.URLError, TimeoutError) as e:
            print(f"  could not reach the store (try {attempt} of {tries}): {e}")
            if attempt == tries:
                raise
        time.sleep(5 * attempt)


def amount_text(row):
    value = row.get("price") if row["outcome"] == "sold" else row.get("current_bid")
    if value in (None, ""):
        return ""
    cur = row.get("currency") or "USD"
    return f"{cur} {SYMBOL.get(cur, '')}{int(round(float(value))):,}"


def to_csv_row(row, matcher):
    """Store row -> bat.csv row, or None when it is not a finished result."""
    if row.get("outcome") not in ("sold", "reserve_not_met") or not row.get("ended_at"):
        return None
    amount = amount_text(row)
    if not amount:
        return None
    ended = dt.datetime.fromisoformat(row["ended_at"].replace("Z", "+00:00")).astimezone(EASTERN)
    slug = slug_of(row["url"])
    label, make = matcher.label(slug, row.get("year"), MODEL_SHARE, MAKE_SHARE)
    year = row.get("year") or words(slug)[0]
    unit = lambda v, w: f"{int(v):,} {w}" if v is not None else ""
    return {
        "auction_url": row["url"],
        "bids": "" if row.get("bid_count") is None else str(row["bid_count"]),
        "comments": "" if row.get("comments") is None else str(row["comments"]),
        "views": unit(row.get("views"), "views"),
        "watchers": unit(row.get("watchers"), "watchers"),
        "sale_amount": amount,
        "sale_date": f"{ended.month}/{ended.day}/{ended.year}",
        "sale_type": "sold" if row["outcome"] == "sold" else "high bid",
        "make": label[0] if label else (make or ""),
        "model": label[1] if label else "",
        "category": matcher.category(label) if label else "",
        "year": f"{int(year)}.0" if year else "",
        MARK: "store",
    }


def number(text):
    d = "".join(c for c in str(text or "") if c.isdigit())
    return int(d) if d else None


def sale_day(text):
    for fmt in ("%m/%d/%y", "%m/%d/%Y"):
        try:
            return dt.datetime.strptime((text or "").strip(), fmt).date()
        except ValueError:
            pass
    return None


def report(existing, store):
    """How far the store can be trusted, measured on listings both hold."""
    held = {slug_of(r["auction_url"]): r for r in existing}
    print("\nSame listing, both sources (second collector's own reading):")
    for f in ("views", "watchers", "comments"):
        ratios = []
        for r in store:
            raw = r.get("raw") or {}
            mine = held.get(slug_of(r["url"]))
            if mine and mine.get(MARK) != "store" and "timestamp_end" in raw:
                a, b = number(raw.get(f)), number(mine.get(f))
                if a and b:
                    ratios.append(a / b)
        if ratios:
            q = statistics.quantiles(ratios, n=10)
            print(f"  {f:<9} n={len(ratios):<5} store/scraper median {statistics.median(ratios):.3f}  (10-90%: {q[0]:.2f}-{q[8]:.2f})")
    rows = [r for r in existing if r.get("make") and r.get("model") and sale_day(r.get("sale_date")) and r.get(MARK) != "store"]
    newest = max(sale_day(r["sale_date"]) for r in rows)
    cut = newest - dt.timedelta(days=21)
    train = [r for r in rows if sale_day(r["sale_date"]) <= cut]
    test = [r for r in rows if sale_day(r["sale_date"]) > cut]
    m = Matcher((slug_of(r["auction_url"]), r["make"], r["model"], r.get("category")) for r in train)
    c = collections.Counter()
    for r in test:
        label, make = m.label(slug_of(r["auction_url"]), None, MODEL_SHARE, MAKE_SHARE)
        c["n"] += 1
        if label:
            c["model given"] += 1
            c["model same"] += plain(label) == plain((r["make"], r["model"]))
        if make:
            c["make given"] += 1
            c["make same"] += squash(make) == squash(r["make"])
    print(f"\nMatcher on the scraper's last three weeks ({c['n']:,} listings it had not seen):")
    print(f"  model given for {100*c['model given']/c['n']:.1f}%, identical label {100*c['model same']/max(c['model given'],1):.1f}%")
    print(f"  make given for  {100*c['make given']/c['n']:.1f}%, right {100*c['make same']/max(c['make given'],1):.2f}%")


def squash(s):
    return "".join(ch for ch in s.lower() if ch.isalnum())


def plain(label):
    import re
    make, model = label
    model = re.sub(r"\(?\b(19|20)\d\d\s*[-–]\s*((19|20)?\d\d)?\)?", "", model)
    return squash(make), squash(model).replace(squash(make), "")


def main(argv=None, store=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("csv")
    ap.add_argument("--check", action="store_true", help="report only; write nothing")
    ap.add_argument("--since", default="2026-11-10", help="earliest end date read from the store")
    a = ap.parse_args(argv)

    with open(a.csv, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        fields = list(reader.fieldnames)
        existing = list(reader)
    store = fetch(a.since) if store is None else store
    print(f"{a.csv}: {len(existing):,} listings. Store: {len(store):,} ended since {a.since}.")

    held = {slug_of(r["auction_url"]) for r in existing}
    matcher = Matcher((slug_of(r["auction_url"]), r.get("make"), r.get("model"), r.get("category"))
                      for r in existing if r.get(MARK) != "store")
    if a.check:
        report(existing, store)

    added = []
    for row in store:
        slug = slug_of(row.get("url"))
        if not slug or slug in held:
            continue
        out = to_csv_row(row, matcher)
        if out:
            held.add(slug)
            added.append(out)
    print(f"\nTo add: {len(added):,} ({sum(r['sale_type']=='sold' for r in added):,} sold); "
          f"model on {sum(bool(r['model']) for r in added):,}, make on {sum(bool(r['make']) for r in added):,}, "
          f"bids on {sum(bool(r['bids']) for r in added):,}")
    for day, n in sorted(collections.Counter(sale_day(r["sale_date"]) for r in added).items()):
        print(f"  {day} {n}")
    print("Examples:")
    for r in added[:: max(len(added) // 25, 1)][:25]:
        print(f"  {slug_of(r['auction_url'])[:46]:<46} {r['make'] or '-':<16} {r['model'] or '-'}")
    if a.check or not added:
        print("\nNothing written." if a.check else "\nNothing to add.")
        return 0
    for f_ in added[0]:
        if f_ not in fields:
            fields.append(f_)
    tmp = a.csv + ".tmp"
    with open(tmp, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields, restval="", lineterminator="\n")
        w.writeheader()
        w.writerows(existing)
        w.writerows(added)
    os.replace(tmp, a.csv)
    print(f"\nWrote {a.csv}: {len(existing) + len(added):,} listings.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
