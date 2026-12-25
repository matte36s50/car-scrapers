"""python test_bat_scraper.py - the scraper against a mock of the results page.

Serves both layouts and the listing pages from memory. Nothing leaves the machine.
"""
import os
import sys
import tempfile

import pandas as pd
from playwright.sync_api import sync_playwright

import bat_scraper as B

DEAD = set()      # listings whose page never shows a result
NO_BIDS = set()


def results_page(new_layout, button):
    card = ("""`<div class="listing-card bg-white-transparent"><div class="thumbnail"><a class="image-overlay" href="${u}"></a></div>
              <div class="content"><div class="content-main"><h3><a class="listing-card-link" href="${u}">1990 Car ${i}</a></h3>Sold for USD $10,000 on 12/23/26</div></div></div>`"""
            if new_layout else """`<a href="${u}">1990 Car ${i} Sold for $10,000 on 12/23/26</a>`""")
    return f"""<title>Auction Results</title>
      <div class="listing-card swiper-slide"><h3><a href="https://bringatrailer.com/listing/promoted/">Promoted</a></h3></div>
      <div id="auctions-completed-container"><div class="listings-container auctions-grid"></div>{button}</div>
      <script>let n = 0; const grid = document.querySelector('.auctions-grid');
        function more() {{ for (let k = 0; k < 36 && n < 90; k++) {{ const i = n++, u = `https://bringatrailer.com/listing/1990-car-${{i}}/`;
          grid.insertAdjacentHTML('beforeend', {card}); }}
          if (n >= 90) document.querySelectorAll('button').forEach(b => b.remove()); }}
        more(); document.querySelectorAll('button').forEach(b => b.onclick = () => setTimeout(more, 200));</script>"""


def listing_page(slug):
    if slug in DEAD:
        return "<h1>Checking your browser</h1>"
    bids = "" if slug in NO_BIDS else '<td class="listing-stats-value number-bids-value">31</td>'
    return f"""<h1 class="listing-title">1990 Car {slug}</h1><span class="info-value noborder-tiny">Sold for <strong>USD $10,000</strong> <span class="date">on 12/23/26</span></span>
      <table><tr>{bids}</tr></table>"""


def handler(page_html):
    def handle(route):
        url = route.request.url
        if "/listing/" in url:
            return route.fulfill(body=listing_page(B.listing_key(url)), content_type="text/html")
        return route.fulfill(body=page_html if "/auctions/results" in url else "", content_type="text/html")
    return handle


class Browser:
    """A browser whose every page is served from memory."""
    def __init__(self, real, html):
        self.real, self.html = real, html

    def new_page(self):
        page = self.real.new_page()
        page.route("**/*", handler(self.html))
        return page

    def close(self):
        self.real.close()


def launch(pw):
    path = os.environ.get("CHROME_PATH")
    return pw.chromium.launch(headless=True, **({"executable_path": path} if path else {}))


def collected(html):
    with sync_playwright() as pw:
        b = Browser(launch(pw), html)
        pairs = B.collect_auction_urls(b.new_page(), max_auctions=500)
        b.close()
    return pairs


KNOWN = '<button class="auctions-footer-button">Show More</button>'
RENAMED = '<div><button class="btn">Filter</button><button class="btn btn-more">Show 36 more</button></div>'


def test_collect():
    for new_layout, button in ((True, KNOWN), (True, RENAMED), (False, KNOWN)):
        pairs = collected(results_page(new_layout, button))
        urls = [u for u, _ in pairs]
        assert len(urls) == len(set(urls)) == 90, (new_layout, len(urls))
        assert not any("promoted" in u for u in urls)
        assert str(pairs[0][1]) == "2026-12-23", pairs[0]
    assert len(collected(results_page(True, ""))) == 36  # no button: first page only


def run(existing, html):
    """run_scraper() with S3, the store and the browser replaced. Returns bat.csv."""
    uploads = []
    real = B.sync_playwright

    class Pw:
        def __enter__(self):
            self.cm = real()
            pw = self.cm.__enter__()
            self.chromium = type("C", (), {"launch": staticmethod(lambda headless: Browser(launch(pw), html))})
            return self

        def __exit__(self, *a):
            return self.cm.__exit__(*a)

    import canonical_store
    saved = B.download_existing_bat_csv, B.upload_to_s3, canonical_store.push_bat_records, B.PAGE_WAIT
    here = os.getcwd()
    with tempfile.TemporaryDirectory() as d:
        os.chdir(d)
        try:
            B.sync_playwright = Pw
            df = pd.DataFrame(existing)
            B.download_existing_bat_csv = lambda: (df, set(df["auction_url"]) - B.refilled_without_bids(df))
            B.upload_to_s3 = lambda *a, **k: uploads.append(a) or True
            canonical_store.push_bat_records = lambda rows: None
            B.PAGE_WAIT = 300
            try:
                B.run_scraper()
            except SystemExit as e:
                return str(e)
            return pd.read_csv("bat.csv")
        finally:
            os.chdir(here)
            B.sync_playwright = real
            B.download_existing_bat_csv, B.upload_to_s3, canonical_store.push_bat_records, B.PAGE_WAIT = saved


def row(i, **kw):
    return {"auction_url": f"https://bringatrailer.com/listing/1990-car-{i}/", "sale_amount": "USD $9,000", "bids": None, "refilled_from": None, **kw}


def test_run():
    html = results_page(True, KNOWN)
    DEAD.add("1990-car-7")
    NO_BIDS.add("1990-car-2")
    out = run([row(0, bids=12), row(1, refilled_from="store", auction_url="http://bringatrailer.com/listing/1990-car-1"),
               row(2, refilled_from="store"), row(7, refilled_from="store"), row(999, bids=5)], html)
    by = {B.listing_key(u): r for u, r in zip(out["auction_url"], out.to_dict("records"))}
    assert len(out) == len(by) == 91, len(out)                                    # 90 on the page + 1 older, none twice
    assert by["1990-car-0"]["bids"] == 12 and by["1990-car-999"]["bids"] == 5     # already read: untouched
    assert by["1990-car-1"]["bids"] == 31 and by["1990-car-1"]["sale_amount"] == "USD $10,000"   # refilled row filled out
    assert by["1990-car-2"]["refilled_from"] == "store"                           # no bids on its page: refilled row kept
    assert by["1990-car-7"]["refilled_from"] == "store" and by["1990-car-7"]["sale_amount"] == "USD $9,000"  # unreadable: kept
    DEAD.add("old-dead")
    NO_BIDS.add("old-blank")
    old = lambda slug, **kw: row(0, **{"auction_url": f"https://bringatrailer.com/listing/{slug}/", "refilled_from": "store", "views": "5,000 views",
                                       "sale_date": "11/30/2026", "sale_type": "sold", "make": "Ford", "model": "Ford Mustang", **kw})
    queue = [old("old-ford"), old("old-unsold", sale_type="high bid"), old("old-bmw", make="BMW", model="BMW X5"), old("old-m3", make="BMW", model="BMW E30 M3"),
             old("old-dead"), old("old-blank"), old("old-given-up", bids_tries=3)]
    assert [B.listing_key(u) for u in B.catch_up_queue(pd.DataFrame(queue), 9)] == ["old-m3", "old-bmw", "old-ford", "old-dead", "old-blank", "old-unsold"]
    out = run(queue, html)
    by = {B.listing_key(u): r for u, r in zip(out["auction_url"], out.to_dict("records"))}
    assert len(out) == len(by) == 89 + 7, len(out)                                # 1990-car-7 can't be read and has no row to keep
    assert by["old-m3"]["bids"] == 31 and by["old-m3"]["views"] == "5,000 views"  # bid count gained, views as recorded
    assert by["old-blank"]["bids_tries"] == 1 and by["old-dead"]["bids_tries"] == 1
    assert by["old-given-up"]["bids_tries"] == 3 and pd.isna(by["old-given-up"]["bids"])
    DEAD.update(f"1990-car-{i}" for i in range(90))
    out = run([row(999, bids=5)], html)
    assert isinstance(out, str) and "could not be read" in out, out               # every page fails: stops, says so


if __name__ == "__main__":
    test_collect()
    test_run()
    print("scraper tests passed")
