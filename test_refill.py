"""Offline tests: python test_refill.py"""
import csv, os, tempfile
import refill_bat_from_store as R
from bat_model_match import Matcher, words

HEAD = ["auction_url","bids","category","comments","end_date","end_timestamp","make","model","sale_amount","sale_date","sale_type","views","watchers","year"]
def old(slug, make, model, cat="Coupes"):
    return {"auction_url": f"https://bringatrailer.com/listing/{slug}/", "make": make, "model": model, "category": cat,
            "sale_date": "11/1/2026", "sale_type": "sold", "sale_amount": "USD $1,000", "bids": "9"}
def new(slug, **k):
    return {"url": f"https://bringatrailer.com/listing/{slug}/", "year": None, "ended_at": "2026-12-01T02:15:00+00:00", "outcome": "sold",
            "price": "38250", "current_bid": "36000", "currency": "USD", "bid_count": None, "views": 11735, "watchers": 1009, "comments": 68, **k}

assert words("2003-bmw-m3-coupe-326") == (2003, ("bmw","m3","coupe"))
assert words("1967-porsche-911") == (1967, ("porsche","911"))
rows = [old(f"200{y}-bmw-m3-coupe-{n}", "BMW", "BMW E46 M3") for y in (1,2,3,4) for n in range(6)]
rows += [old(f"198{y}-bmw-m3-{n}", "BMW", "BMW E30 M3") for y in (7,8,9) for n in range(6)]
rows += [old(f"200{y}-ducati-monster-{n}", "Ducati", "Ducati Monster", "Motorcycles") for y in (1,2,3) for n in range(6)]
with tempfile.TemporaryDirectory() as d:
    p = os.path.join(d, "bat.csv")
    with open(p, "w", newline="") as f:
        w = csv.DictWriter(f, HEAD, restval=""); w.writeheader(); w.writerows(rows)
    store = [new("2003-bmw-m3-coupe-326", year=2003), new("1988-bmw-m3-77", year=1988, outcome="reserve_not_met", price=None),
             new("2002-ducati-monster-9", year=2002), new("1958-berkeley-se492-4", year=1958), new("2001-bmw-m3-coupe-0", year=2001, price="5"),
             new("2004-x-1", outcome="unknown")]
    before = open(p).read()
    R.main([p, "--check", "--since", "2026-11-10"], store=store) if False else None
    R.main([p], store=store)
    out = {R.slug_of(r["auction_url"]): r for r in csv.DictReader(open(p))}
    a = out["2003-bmw-m3-coupe-326"]
    assert (a["make"], a["model"]) == ("BMW", "BMW E46 M3"), a
    assert a["sale_date"] == "11/30/2026" and a["sale_amount"] == "USD $38,250" and a["bids"] == "" and a["views"] == "11,735 views"
    b = out["1988-bmw-m3-77"]; assert b["model"] == "BMW E30 M3" and b["sale_type"] == "high bid" and b["sale_amount"] == "USD $36,000"
    assert out["2002-ducati-monster-9"]["category"] == "Motorcycles"
    assert out["1958-berkeley-se492-4"]["make"] == ""            # nothing like it: left empty, not guessed
    assert out["2001-bmw-m3-coupe-0"]["sale_amount"] == "USD $1,000"  # already held: untouched
    assert "2004-x-1" not in out
    once = open(p).read(); R.main([p], store=store); assert open(p).read() == once
# The store is read in short date windows that cover every day once, and pages
# are followed to the end even when the server caps them.
import datetime as dt
from refill_bat_from_store import fetch
calls = []
def fake(params):
    p = {}
    for k, v in params:
        p.setdefault(k, []).append(v)
    lo, hi = p["ended_at"][0][4:], p["ended_at"][1][3:]
    calls.append((lo, hi))
    assert p["status"] == ["eq.ended"], "without it the request reads the whole table"
    days = [str(dt.date.fromisoformat(lo) + dt.timedelta(d)) for d in range((dt.date.fromisoformat(hi) - dt.date.fromisoformat(lo)).days)]
    held = [{"id": f"{d}-{n}"} for d in days for n in range(5)]
    return held[p["offset"][0]:][:4]
got = [r["id"] for r in fetch("2026-11-10", until=dt.date(2026, 11, 20), get=fake)]
assert len(got) == len(set(got)) == 50, len(got)
assert max(hi for _, hi in calls) == "2026-11-20"

print("refill tests passed")
