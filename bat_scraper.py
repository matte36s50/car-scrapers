import re
import os
import json
import csv
import pandas as pd
import datetime
import time
from playwright.sync_api import sync_playwright, TimeoutError as PlaywrightTimeoutError
import boto3
from botocore.exceptions import NoCredentialsError

print("=" * 60)
print("BAT SCRAPER STARTING (FIXED MODEL PARSING)")
print(f"Timestamp: {datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
print("=" * 60)

print("\n[1/8] Importing libraries...")
print("All imports successful")

# === S3 UPLOAD CODE ===
def upload_to_s3(file_name, bucket, object_name=None):
    s3 = boto3.client('s3')
    if object_name is None:
        object_name = file_name
    try:
        s3.upload_file(file_name, bucket, object_name)
        print(f"File {file_name} uploaded to s3://{bucket}/{object_name}")
        return True
    except NoCredentialsError:
        print("AWS credentials not available")
        return False
    except Exception as e:
        print(f"Upload failed: {e}")
        return False

def listing_key(url):
    """The listing's own name, so http/https or a trailing slash can't split it."""
    m = re.search(r'/listing/([^/?#]+)', str(url))
    return m.group(1).lower() if m else str(url)

def refilled_without_bids(df):
    """Addresses of rows the store refill added with no bid count.

    refill_bat_from_store.py fills in results this scraper missed, but the store
    has no bid counts. Those listings are still worth reading here.
    """
    if not {'auction_url', 'refilled_from', 'bids'} <= set(df.columns):
        return set()
    rows = df[(df['refilled_from'] == 'store') & df['bids'].isna()]
    return set(rows['auction_url'].dropna().values)

def catch_up_queue(df, limit):
    """Older refilled listings still to be read for a bid count, most wanted first:
    cars in the BMW CI and MBCI indexes, then other BMW and Mercedes-Benz, then
    sold before unsold, newest first. Three tries each, so a listing with no bid
    count to find drops out of the queue."""
    wanted = {listing_key(u) for u in refilled_without_bids(df)}
    if not wanted:
        return []
    rows = df[df['auction_url'].map(listing_key).isin(wanted)].copy()
    tries = pd.to_numeric(rows[TRIES], errors='coerce').fillna(0) if TRIES in rows else pd.Series(0, index=rows.index)
    rows = rows.assign(_tries=tries)[tries < MAX_TRIES]
    text = lambda col: rows[col].fillna('').astype(str) if col in rows else pd.Series('', index=rows.index)
    makes, models = text('make'), text('model')
    index = {k: {m.lower() for m in v} for k, v in INDEX_MODELS.items()}
    # The make is sometimes repeated in the model: "BMW E30 M3".
    bare = lambda make, model: model[len(make):].strip().lower() if model.lower().startswith(make.lower()) else model.lower()
    rows['_index'] = [bare(k, m) not in index.get(k, ()) for k, m in zip(makes, models)]
    rows['_make'] = ~makes.isin(INDEX_MODELS)
    rows['_unsold'] = text('sale_type') != 'sold'
    rows['_date'] = pd.to_datetime(text('sale_date'), format='%m/%d/%Y', errors='coerce')
    rows = rows.sort_values(['_tries', '_index', '_make', '_unsold', '_date'], ascending=[True, True, True, True, False])
    print(f"Catch-up: {len(rows)} older listings still need a bid count")
    return rows['auction_url'].tolist()[:limit]

def download_existing_bat_csv():
    """Download existing bat.csv from S3 to append to it"""
    print("\n[2/8] Downloading existing data from S3...")
    s3 = boto3.client('s3')
    try:
        s3.download_file('my-mii-reports', 'bat.csv', 'existing_bat.csv')
        print(f"Downloaded existing bat.csv from S3")
        
        # Load existing data
        existing_df = pd.read_csv('existing_bat.csv', low_memory=False)
        print(f"Found {len(existing_df)} existing rows")
        
        # Get existing URLs to avoid duplicates
        existing_urls = set(existing_df['auction_url'].dropna().values) if 'auction_url' in existing_df.columns else set()
        existing_urls -= refilled_without_bids(existing_df)
        
        return existing_df, existing_urls
    except s3.exceptions.NoSuchKey:
        print("No existing bat.csv in S3 - starting fresh")
        return pd.DataFrame(), set()
    except Exception as e:
        print(f"Could not download existing data: {e}")
        return pd.DataFrame(), set()

def extract_year_from_url(url):
    """Extract year from BAT URL pattern"""
    if not url:
        return None

    try:
        # Allow years up to 5 years in the future (for upcoming model years)
        max_year = datetime.datetime.now().year + 5

        # Primary pattern: /listing/YYYY-make-model/
        match = re.search(r'/listing/(\d{4})-', url)
        if match:
            year = int(match.group(1))
            if 1900 <= year <= max_year:
                return year

        # Secondary pattern: look for YYYY in the URL path after listing/
        match = re.search(r'/listing/[^/]*?(\d{4})', url)
        if match:
            year = int(match.group(1))
            if 1900 <= year <= max_year:
                return year

        return None
    except Exception as e:
        print(f"Error extracting year from URL {url}: {e}")
        return None

def extract_year_from_title(title):
    """Extract year from title"""
    if not title:
        return None

    try:
        # Allow years up to 5 years in the future (for upcoming model years)
        max_year = datetime.datetime.now().year + 5

        # Pattern 1: Year at start "2007 Mercedes-Benz"
        match = re.search(r'^(\d{4})\s+', title)
        if match:
            year = int(match.group(1))
            if 1900 <= year <= max_year:
                return year

        # Pattern 2: Year in parentheses "(2007)"
        match = re.search(r'\((\d{4})\)', title)
        if match:
            year = int(match.group(1))
            if 1900 <= year <= max_year:
                return year

        # Pattern 3: Any 4-digit year in title
        match = re.search(r'\b(\d{4})\b', title)
        if match:
            year = int(match.group(1))
            if 1900 <= year <= max_year:
                return year

        return None
    except Exception as e:
        print(f"Error extracting year from title {title}: {e}")
        return None

def extract_model_from_url(url):
    """
    Extract proper model name from BaT URL slug
    Example: /listing/2007-mercedes-benz-sl65-amg-37/ -> SL65 AMG
    """
    if not url:
        return None
    
    try:
        # Extract the slug between /listing/ and the trailing /
        match = re.search(r'/listing/([^/]+)/', url)
        if not match:
            return None
        
        slug = match.group(1)
        
        # Remove trailing number if present (e.g., "-37" in the example)
        slug = re.sub(r'-\d+$', '', slug)
        
        # Split by hyphens
        parts = slug.split('-')
        
        # Remove year if it's the first part
        if parts and re.match(r'^\d{4}$', parts[0]):
            parts = parts[1:]
        
        # Remove common make names (we already have "make" field)
        common_makes = {'mercedes', 'benz', 'porsche', 'ferrari', 'bmw', 'audi', 
                       'ford', 'chevrolet', 'dodge', 'toyota', 'honda', 'nissan'}
        parts = [p for p in parts if p.lower() not in common_makes]
        
        # Join remaining parts with spaces and title case
        if parts:
            model = ' '.join(parts).upper()
            # Keep common patterns uppercase (AMG, GT, SL, etc.)
            return model
        
        return None
        
    except Exception as e:
        print(f"Error extracting model from URL {url}: {e}")
        return None

def is_generic_model(model_str):
    """
    Check if the model string is too generic and should be replaced
    """
    if not model_str:
        return True
    
    model_lower = model_str.lower().strip()
    
    # Generic patterns that should be replaced
    generic_patterns = [
        'mercedes-benz amg',
        'mercedes amg',
        'bmw m',
        'porsche turbo',
        'ford mustang',  # Too generic without generation
        'chevrolet corvette',  # Too generic without generation
    ]
    
    return any(pattern in model_lower for pattern in generic_patterns)

# CONFIGURATION
BASE_URL = "https://bringatrailer.com"
RESULTS_URL = f"{BASE_URL}/auctions/results/"
MAX_AUCTIONS = 500
MAX_FAILED_IN_A_ROW = 10

# Bid counts for the sales refill_bat_from_store.py added while the scraper was
# broken (24 November to 21 December 2026). Each run reads some of them after the
# newest results, until none are left.
CATCH_UP_PER_RUN = 500
CATCH_UP_UNTIL_MIN = 120   # start no more of them this long into a run
MAX_TRIES = 3
TRIES = "bids_tries"
# Models in the BMW CI, MBCI and MBCI Emerging, by Bring a Trailer's names
# (market-interest-score-app: hagi-indexes.js and data/models.csv).
INDEX_MODELS = {
    "BMW": {
        "2002 Turbo", "2002ti", "2002tii", "503", "507", "E21 3-Series", "E24 6-Series",
        "E24 M6 & M635CSi", "E28 M5", "E30 M3", "E31 8-Series", "E46 M3", "E9 Coupe", "M1", "Z1",
        "Z3 M Coupe", "Z3 M Roadster", "Z4 M Coupe", "Z8",
    },
    "Mercedes-Benz": {
        "190SL", "300CE CABRIOLET", "300SL Gullwing & Roadster", "320 CABRIOLET A", "450SEL 6.9",
        "500E & E500", "600", "A124 300CE Cabriolet", "W111 Coupe & Cabriolet", "W113 SL",
        "W124 500E & E500", "W186 & W189 Adenauer", "W186, W188, & W189 Adenauer", "W187 220",
    },
}
PAGE_WAIT = 20_000  # how long a listing page gets to show its result

SELECTORS = {
    # results page
    # Each result is a card with the link inside it (since late November 2026).
    # Before that the link itself was the tile; both are read.
    "tile": "#auctions-completed-container .listings-container.auctions-grid > .listing-card, "
            "#auctions-completed-container > div.listings-container.auctions-grid > a",
    "load_more": "button.auctions-footer-button",
    # auction page
    "sale_span": "span.info-value.noborder-tiny",
    "sale_amount": "span.info-value.noborder-tiny > strong",
    "comments": "a > span > span.info-value",
    "bids": "td.listing-stats-value.number-bids-value",
    "views": "#listing-actions-stats > div:nth-child(1) > span",
    "watchers": "#listing-actions-stats > div:nth-child(2) > span",
    "end_span": "#listing-bid > tbody > tr:nth-child(2) > td.listing-stats-value > span",
    "title": "h1.listing-title",
    "seller_type": "div.item.additional",
    "group_items": "div.group-item-wrap > div.group-item",
}

def parse_tile_date(text):
    """Try to extract a sale date from BaT results tile text content.

    BaT tiles typically show the end date as 'January 15, 2026' or '1/15/26'.
    Returns a datetime.date or None if no date could be parsed.
    """
    if not text:
        return None
    try:
        m = re.search(
            r'\b(January|February|March|April|May|June|July|August'
            r'|September|October|November|December)\s+(\d{1,2}),?\s+(\d{4})\b', text)
        if m:
            return datetime.datetime.strptime(
                f"{m.group(1)} {m.group(2)} {m.group(3)}", "%B %d %Y"
            ).date()
        m = re.search(
            r'\b(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)\s+(\d{1,2}),?\s+(\d{4})\b', text)
        if m:
            return datetime.datetime.strptime(
                f"{m.group(1)} {m.group(2)} {m.group(3)}", "%b %d %Y"
            ).date()
        m = re.search(r'\b(\d{1,2})/(\d{1,2})/(\d{2,4})\b', text)
        if m:
            month, day, year = int(m.group(1)), int(m.group(2)), int(m.group(3))
            if year < 100:
                year += 2000
            if 1 <= month <= 12 and 1 <= day <= 31 and 2000 <= year <= 2100:
                return datetime.date(year, month, day)
    except Exception:
        pass
    return None


def describe_unexpected_page(page, response, tile_sel):
    """Log what came back when the auction tiles never appeared.

    "Page loaded, then a timeout" fits both a changed layout and a security
    check served in place of the results, and the fixes are different. From
    25 November 2026 every run hit this and the log could not say which.
    Reads the page as served and changes nothing.
    """
    try:
        links = page.evaluate("document.querySelectorAll('a[href*=\"/listing/\"]').length")
        hidden = page.evaluate("s => document.querySelectorAll(s).length", tile_sel)
        print("  [RESULTS PAGE] No visible auction tiles.")
        print(f"    HTTP status  : {response.status if response else 'unknown'}")
        print(f"    landed on    : {page.url}")
        print(f"    page title   : {page.title()!r}")
        print(f"    listing links: {links} (many = the layout changed; none = probably not the results page)")
        print(f"    tiles matching the selector but not visible: {hidden}")
        # Where the listing links sit now, so the "tile" selector can be updated.
        where = page.evaluate("""() => {
            const step = e => e.tagName.toLowerCase() + (e.id ? '#' + e.id : '') +
                [...e.classList].slice(0, 3).map(c => '.' + c).join('');
            const found = {};
            document.querySelectorAll('a[href*="/listing/"]').forEach(a => {
                const path = [];
                for (let e = a; e && e !== document.body && path.length < 5; e = e.parentElement) path.unshift(step(e));
                const k = path.join(' > ');
                (found[k] = found[k] || { n: 0, text: a.textContent.replace(/\\s+/g, ' ').trim().slice(0, 120) }).n++;
            });
            return Object.entries(found).sort((a, b) => b[1].n - a[1].n).slice(0, 6).map(([k, v]) => [v.n, k, v.text]);
        }""")
        for n, path, text in where:
            print(f"    {n} links at {path}\n        e.g. {text!r}")
    except Exception as e:
        print(f"  [RESULTS PAGE] Could not describe the page: {e}")


def describe_buttons(page):
    """Log the buttons under the results, so a changed "load more" can be found."""
    try:
        for tag, cls, text in page.evaluate("""() => [...document.querySelectorAll('#auctions-completed-container button')].slice(0, 12)
                .map(b => [b.tagName.toLowerCase(), b.className, b.textContent.replace(/\\s+/g, ' ').trim().slice(0, 60)])"""):
            print(f"    button: {tag}.{cls!r} {text!r}")
    except Exception as e:
        print(f"    Could not list the buttons: {e}")


def collect_auction_urls(page, results_url=RESULTS_URL, max_auctions=MAX_AUCTIONS,
                         start_date=None, end_date=None):
    """Collect auction URLs from results page, with optional date-based early stopping.

    Uses only page.evaluate() / eval_on_selector_all() to avoid the
    Playwright ElementHandle serialization bug ('dict' has no attr '_object')
    that triggers after many dynamic DOM updates.

    Returns a list of (url, tile_date) tuples where tile_date is a datetime.date
    extracted from the tile text, or None if it could not be parsed.
    """
    tile_sel = SELECTORS["tile"]
    btn_sel  = SELECTORS["load_more"]

    collect_start_dt = datetime.datetime.strptime(start_date, "%Y-%m-%d").date() if start_date else None

    print(f"\n[4/8] Navigating to results page: {results_url}")
    response = page.goto(results_url, timeout=60_000)
    print(f"Page loaded (HTTP {response.status if response else 'unknown'})")

    try:
        page.wait_for_selector(tile_sel)
    except PlaywrightTimeoutError:
        describe_unexpected_page(page, response, tile_sel)
        raise
    print("Auction tiles found")

    pairs = []   # (url, tile_date | None)
    loaded = 0
    consecutive_failures = 0
    max_failures = 3
    consecutive_too_old_collect = 0

    while loaded < max_auctions:
        # Count tiles entirely in JS — never create an ElementHandle
        current = page.evaluate("s => document.querySelectorAll(s).length", tile_sel)
        print(f"Loaded {current}/{max_auctions} listings")

        if current == loaded:
            consecutive_failures += 1
            print(f"No new listings loaded (attempt {consecutive_failures}/{max_failures})")
            if consecutive_failures >= max_failures:
                print("Reached end of listings or load button not working")
                break
        else:
            consecutive_failures = 0

        # Batch-extract hrefs + tile text in JS for date-based early stopping.
        # text is capped at 600 chars — enough to contain the sale date.
        batch_limit = min(current, max_auctions)
        new_items = page.evaluate(
            """([sel, start, end]) =>
                Array.from(document.querySelectorAll(sel))
                     .slice(start, end)
                     .map(el => {
                         const a = el.matches('a') ? el : el.querySelector('a[href*="/listing/"]');
                         return [
                             (a && a.getAttribute('href')) || '',
                             el.textContent.replace(/\\s+/g, ' ').trim().slice(0, 600)
                         ];
                     })""",
            [tile_sel, loaded, batch_limit]
        )
        stop_early = False
        for item in new_items:
            href, text = item[0], item[1]
            if not href:
                continue
            url = href if href.startswith("http") else BASE_URL + href
            tile_dt = parse_tile_date(text)
            pairs.append((url, tile_dt))
            # Stop loading more tiles once we've scrolled far enough past start_date
            if collect_start_dt and tile_dt:
                if tile_dt < collect_start_dt:
                    consecutive_too_old_collect += 1
                    if consecutive_too_old_collect >= 10:
                        print(f"  [COLLECT] Early stop: 10 consecutive tiles before "
                              f"start_date {collect_start_dt}")
                        stop_early = True
                        break
                else:
                    consecutive_too_old_collect = 0
        if stop_early:
            break

        loaded = current
        if loaded >= max_auctions:
            break

        # The button's class may have changed with the layout: fall back to a
        # visible button under the results that says it shows or loads more.
        btn_sel = page.evaluate(
            """sel => {
                if (document.querySelector(sel)) return sel;
                const box = document.querySelector('#auctions-completed-container');
                const b = box && [...box.querySelectorAll('button, a')].find(e =>
                    /\\b(show|load)( \\d+)? more\\b/i.test(e.textContent) && e.getBoundingClientRect().height > 0);
                if (!b) return sel;
                b.setAttribute('data-mii-load-more', '');
                return '[data-mii-load-more]';
            }""",
            SELECTORS["load_more"]
        )

        # Check button existence + visibility entirely in JS
        btn_state = page.evaluate(
            """sel => {
                const b = document.querySelector(sel);
                if (!b) return 'missing';
                const r = b.getBoundingClientRect();
                return (r.width > 0 && r.height > 0) ? 'visible' : 'hidden';
            }""",
            btn_sel
        )
        if btn_state == 'missing':
            print("Load more button not found - reached end of listings")
            describe_buttons(page)
            break
        if btn_state == 'hidden':
            print("Load more button not visible - reached end of listings")
            break

        print("Clicking load more button...")
        # Use locator().click() for proper mouse-event dispatch (JS .click()
        # is synthetic and may not trigger all BaT event listeners)
        page.locator(btn_sel).scroll_into_view_if_needed()
        page.wait_for_timeout(500)
        page.locator(btn_sel).click()
        page.wait_for_timeout(1000)

        # Poll for new tiles. Timeout scales up with page size — a DOM with
        # thousands of nodes takes longer to render after each "load more".
        # Retry the click once if the first poll window expires (the network
        # request may have completed but rendering was still in progress).
        loaded_new = False
        for attempt in range(2):
            poll_deadline = 60_000 if loaded > 5_000 else 30_000
            poll_interval = 500
            elapsed = 0
            while elapsed < poll_deadline:
                page.wait_for_timeout(poll_interval)
                elapsed += poll_interval
                new_count = page.evaluate("s => document.querySelectorAll(s).length", tile_sel)
                if new_count > loaded:
                    print("Successfully loaded more listings")
                    loaded_new = True
                    break
            if loaded_new:
                break
            if attempt == 0:
                print(f"Timeout after {poll_deadline}ms — retrying click...")
                page.locator(btn_sel).click()
                page.wait_for_timeout(2000)

        if not loaded_new:
            print(f"Load more did not respond after 2 attempts — stopping collection")
            break

    print(f"Collection complete: found {len(pairs)} auction URLs")
    return pairs

def parse_auction(browser, url):
    """Parse individual auction page - creates fresh page each time"""
    # Create a completely fresh page for this auction
    page = None
    try:
        page = browser.new_page()
        page.set_default_timeout(30000)  # 30 second timeout
        
        page.goto(url, timeout=45_000, wait_until="domcontentloaded")
        page.wait_for_selector(SELECTORS["sale_span"], timeout=PAGE_WAIT)
        
    except PlaywrightTimeoutError:
        print(f"    Timeout loading page")
        if page:
            page.close()
        return {"auction_url": url, "error": "timeout"}
    except Exception as e:
        error_str = str(e)
        if "'dict' object has no attribute" in error_str:
            print(f"    Dict error detected, skipping")
        else:
            print(f"    Failed to load: {error_str[:80]}")
        if page:
            page.close()
        return {"auction_url": url, "error": "load_failed"}
    
    record = {"auction_url": url}

    # Sale Type & optional sale_date
    try:
        if (sale_span := page.query_selector(SELECTORS["sale_span"])):
            text = sale_span.inner_text().strip()
            record["sale_type"] = "sold" if text.lower().startswith("sold for") else "high bid"
            if (date_el := sale_span.query_selector("span.date")):
                record["sale_date"] = date_el.inner_text().replace("on ", "").strip()
    except Exception as e:
        print(f"    Error parsing sale type: {str(e)[:50]}")

    # Simple stats (amount, comments, bids, views, watchers)
    for key in ("sale_amount", "comments", "bids", "views", "watchers"):
        try:
            if (el := page.query_selector(SELECTORS[key])):
                record[key] = el.inner_text().strip()
        except:
            pass

    # Auction end date & timestamp
    try:
        if (end_el := page.query_selector(SELECTORS["end_span"])):
            record["end_date"] = end_el.inner_text().strip()
            record["end_timestamp"] = end_el.get_attribute("data-ends")
    except:
        pass

    # Title
    title = ""
    try:
        if (title_el := page.query_selector(SELECTORS["title"])):
            title = title_el.inner_text().strip()
            record["title"] = title
            record["model"] = title  # Initial fallback
    except:
        pass

    # Year extraction
    year = None
    try:
        year = extract_year_from_url(url)
        if year:
            print(f"    Year from URL: {year}")
        
        if not year and title:
            year = extract_year_from_title(title)
            if year:
                print(f"    Year from title: {year}")
    except:
        pass
    
    record["year"] = year

    # Seller type
    try:
        if (seller_el := page.query_selector(SELECTORS["seller_type"])):
            record["seller_type"] = seller_el.inner_text().split(":", 1)[-1].strip()
    except:
        pass

    # Make, Model, Era, Origin, Category from group items
    group_item_model = None
    try:
        for gi in page.query_selector_all(SELECTORS["group_items"]):
            if lbl_el := gi.query_selector("strong.group-title-label"):
                lbl = lbl_el.inner_text().strip()
                content = gi.inner_text().replace(lbl, "").strip()
                if content:
                    if lbl.lower() == 'model':
                        group_item_model = content
                        # Don't set it yet - we'll validate it first
                    else:
                        record[lbl.lower()] = content
    except:
        pass

    # SMART MODEL SELECTION
    # Priority: URL slug (if group-item is generic) > group-item > title
    url_model = extract_model_from_url(url)
    
    if group_item_model and not is_generic_model(group_item_model):
        # Group item model is good, use it
        record['model'] = group_item_model
        print(f"    Model from group-item: {group_item_model}")
    elif url_model:
        # Use URL slug model (group-item was generic or missing)
        record['model'] = url_model
        if group_item_model:
            print(f"    Model from URL (generic group-item '{group_item_model}' replaced): {url_model}")
        else:
            print(f"    Model from URL: {url_model}")
    elif group_item_model:
        # Use generic model as last resort
        record['model'] = group_item_model
        print(f"    Model from group-item (generic): {group_item_model}")
    # else: Keep the title as model (already set earlier)

    # Close the page before returning
    page.close()
    return record

def run_scraper(start_date=None, end_date=None, max_auctions=MAX_AUCTIONS,
                rescrape_urls=None):
    """Main scraper function"""
    print(f"\nStarting BAT Scraper - {datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")

    if rescrape_urls:
        print(f"[RESCRAPE MODE] {len(rescrape_urls)} URL(s) supplied — these will be "
              f"re-scraped even if already in bat.csv, and re-pushed to the canonical store")

    is_backfill = bool(start_date or end_date)
    start_dt = datetime.datetime.strptime(start_date, "%Y-%m-%d").date() if start_date else None
    end_dt   = datetime.datetime.strptime(end_date,   "%Y-%m-%d").date() if end_date   else None

    if is_backfill:
        print(f"[BACKFILL MODE] Date range: {start_date or 'unset'} → {end_date or 'unset'}")
        print(f"[BACKFILL MODE] Tile dates extracted during collection will be used to "
              f"skip page visits outside the target range")

    # Download existing data from S3
    existing_df, existing_urls = download_existing_bat_csv()
    
    refilled = {listing_key(u) for u in refilled_without_bids(existing_df)}
    started, catch_up, tried = time.monotonic(), set(), []
    new_data = []
    years_extracted = []
    models_from_url = 0
    collection_error = None
    
    print("\n[3/8] Initializing Playwright browser...")
    with sync_playwright() as pw:
        print("Playwright context created")
        
        print("Launching Chromium browser (headless mode)...")
        browser = pw.chromium.launch(headless=True)
        print("Browser launched successfully")
        
        try:
            if rescrape_urls:
                # Repair path: no results-page collection, no already-scraped
                # filter. drop_duplicates(keep='last') below replaces the old
                # CSV rows, and the canonical push overwrites the store's copy
                # — used when BaT changes a result after we first scraped it.
                print("\n[5/8] Skipping URL collection (rescrape mode)")
                print(f"\n[6/8] Re-scraping {len(rescrape_urls)} supplied URL(s)...")
                urls_to_scrape = [(url, None) for url in rescrape_urls]
            else:
                print("Creating page for URL collection...")
                collection_page = browser.new_page()
                print("Page created successfully")

                print("\n[5/8] Collecting auction URLs...")
                pairs = collect_auction_urls(
                    collection_page, results_url=RESULTS_URL, max_auctions=max_auctions,
                    start_date=start_date, end_date=end_date
                )

                # Close the collection page
                collection_page.close()
                print("Closed URL collection page")

                print(f"\n[6/8] Filtering URLs...")
                # Log a sample so we can verify tile-date extraction is working
                if pairs:
                    sample = [(u, str(d)) for u, d in pairs[:3]]
                    print(f"Sample (url, tile_date) (first 3): {sample}")
                # Filter out URLs we've already scraped
                have = {listing_key(u) for u in existing_urls}
                urls_to_scrape = [(url, td) for url, td in pairs if listing_key(url) not in have]
                print(f"Total URLs collected: {len(pairs)}")
                print(f"Already scraped: {len(pairs) - len(urls_to_scrape)}")
                print(f"New URLs to scrape: {len(urls_to_scrape)}")

                if not is_backfill:
                    listed = {listing_key(u) for u, _ in urls_to_scrape}
                    older = [u for u in catch_up_queue(existing_df, CATCH_UP_PER_RUN + len(listed))
                             if listing_key(u) not in listed][:CATCH_UP_PER_RUN]
                    catch_up = {listing_key(u) for u in older}
                    urls_to_scrape += [(u, None) for u in older]
                    print(f"Older listings to read for bid counts: {len(older)}")

            print(f"\n[7/8] Scraping individual auction pages...")
            consecutive_too_old = 0
            consecutive_failed = 0
            for i, (url, tile_dt) in enumerate(urls_to_scrape, 1):
                try:
                    if listing_key(url) in catch_up:
                        if time.monotonic() - started > CATCH_UP_UNTIL_MIN * 60:
                            print("  Time is up for older listings; the next run carries on")
                            break
                        tried.append(listing_key(url))
                    print(f"\n[{i}/{len(urls_to_scrape)}] Processing: {url}"
                          + (f" [tile_date={tile_dt}]" if tile_dt else ""))

                    # Pre-filter using tile date to avoid visiting out-of-range pages.
                    # Tile dates aren't verified (they're scraped from tile text), so
                    # we still do page-level sale_date verification below as ground truth.
                    if is_backfill and tile_dt:
                        if end_dt and tile_dt > end_dt:
                            print(f"  [PRE-FILTER] Skip — tile_date {tile_dt} after end_date {end_dt}")
                            continue
                        if start_dt and tile_dt < start_dt:
                            consecutive_too_old += 1
                            print(f"  [PRE-FILTER] Skip — tile_date {tile_dt} before start_date {start_dt}"
                                  f" ({consecutive_too_old}/10)")
                            if consecutive_too_old >= 10:
                                print("  [PRE-FILTER] 10 consecutive out-of-range — stopping early")
                                break
                            continue
                        else:
                            consecutive_too_old = 0

                    # Pass browser instead of page - function creates its own page
                    data = parse_auction(browser, url)

                    # A listing that could not be read is not kept: a row with
                    # nothing in it would stop the store refill from filling it
                    # in, and would replace a refilled row. The next run tries
                    # again. Ten in a row means the pages changed or the site is
                    # turning us away, so stop asking.
                    if data.get("error"):
                        consecutive_failed += 1
                        if consecutive_failed >= MAX_FAILED_IN_A_ROW:
                            print(f"  Stopping: {consecutive_failed} listings in a row could not be read")
                            tried = tried[:-consecutive_failed]  # not the listings' fault
                            collection_error = collection_error or RuntimeError("listing pages could not be read")
                            break
                        continue
                    consecutive_failed = 0
                    # A refilled row is only replaced by a fuller reading.
                    if listing_key(url) in refilled and not (data.get("bids") and data.get("sale_amount")):
                        print("  No bid count on the page; keeping the refilled row")
                        continue

                    # Views and comments keep growing after a sale. Every other row
                    # was read within a day or so, so an old listing keeps the
                    # counts recorded at the time and gains its bid count.
                    if listing_key(url) in catch_up:
                        kept = existing_df[existing_df['auction_url'].map(listing_key) == listing_key(url)].iloc[-1]
                        for col in ('views', 'watchers', 'comments'):
                            if pd.notna(kept.get(col)):
                                data[col] = kept[col]

                    # Backfill date-range enforcement
                    if is_backfill and data.get('sale_date'):
                        try:
                            auction_dt = None
                            for fmt in ("%m/%d/%Y", "%m/%d/%y", "%B %d, %Y", "%b %d, %Y"):
                                try:
                                    auction_dt = datetime.datetime.strptime(
                                        data['sale_date'].strip(), fmt
                                    ).date()
                                    break
                                except ValueError:
                                    continue
                            if auction_dt:
                                if end_dt and auction_dt > end_dt:
                                    print(f"  [BACKFILL] Skip {auction_dt} — after end_date {end_dt}")
                                    continue
                                if start_dt and auction_dt < start_dt:
                                    consecutive_too_old += 1
                                    print(f"  [BACKFILL] Skip {auction_dt} — before start_date {start_dt} ({consecutive_too_old}/10)")
                                    if consecutive_too_old >= 10:
                                        print("  [BACKFILL] 10 consecutive out-of-range — stopping early")
                                        break
                                    continue
                                else:
                                    consecutive_too_old = 0
                        except Exception as date_err:
                            print(f"  [BACKFILL] Could not parse sale_date '{data.get('sale_date')}': {date_err}")

                    new_data.append(data)

                    # Track year extraction success
                    if data.get('year'):
                        years_extracted.append(data['year'])

                    # Track URL model extraction
                    if 'Model from URL' in str(data):
                        models_from_url += 1

                    year_display = f"({data.get('year', 'No Year')})"
                    sale_type = data.get('sale_type', 'N/A')
                    sale_amount = data.get('sale_amount', 'N/A')
                    model_display = data.get('model', 'N/A')[:40]
                    print(f"  Result: {year_display} {model_display} - {sale_type} - {sale_amount}")

                except Exception as e:
                    print(f"  Unexpected error: {str(e)[:80]}")

        except Exception as e:
            collection_error = e
            print(f"Error during URL collection: {e}")
            print("Proceeding with any data collected...")
        
        finally:
            print("\nClosing browser...")
            browser.close()
            print("Browser closed")

    if not new_data:
        print("\nNo new data collected.")
        if collection_error is not None:
            # "Nothing new" and "could not look" are different results.
            raise SystemExit(f"BaT scrape FAILED: {str(collection_error)[:120]}")
        return

    print(f"\n[8/8] Processing and saving data...")
    # Create DataFrame from new data
    new_df = pd.DataFrame(new_data)
    print(f"Created DataFrame with {len(new_df)} new rows")
    
    # Combine with existing data
    if not existing_df.empty:
        if tried:
            now = existing_df['auction_url'].map(listing_key).isin(set(tried))
            before = pd.to_numeric(existing_df[TRIES], errors='coerce').fillna(0) if TRIES in existing_df else 0
            existing_df[TRIES] = (before + now.astype(int)).where(lambda n: n > 0)
        read = set(new_df['auction_url'].map(listing_key)) & refilled
        if read:
            print(f"Replacing {len(read)} refilled rows with full readings")
            existing_df = existing_df[~existing_df['auction_url'].map(listing_key).isin(read)]
        combined_df = pd.concat([existing_df, new_df], ignore_index=True)
        # Remove duplicates based on auction_url
        combined_df = combined_df.drop_duplicates(subset=['auction_url'], keep='last')
        print(f"Combined data: {len(combined_df)} total rows")
    else:
        combined_df = new_df
        print(f"New dataset: {len(combined_df)} rows")
    
    # Save to CSV
    combined_df.to_csv("bat.csv", index=False)
    print(f"Saved to bat.csv")

    # Dual-write this run's new records to the canonical store (no-op unless
    # SUPABASE_URL/SUPABASE_SERVICE_ROLE_KEY are set; never breaks the CSV path)
    import canonical_store
    canonical_store.push_bat_records(new_data)

    # Show summary
    print(f"\n" + "=" * 60)
    print("=== SUMMARY ===")
    print(f"Total auctions in file: {len(combined_df)}")
    print(f"New auctions added: {len(new_data)}")
    if years_extracted:
        print(f"Years successfully extracted: {len(years_extracted)}/{len(new_data)}")
        success_rate = len(years_extracted) / len(new_data) * 100
        print(f"Year extraction success rate: {success_rate:.1f}%")
    print(f"Models extracted from URL: {models_from_url}")
    print("=" * 60)

    # Upload to S3
    print("\nUploading bat.csv to S3...")
    if upload_to_s3("bat.csv", "my-mii-reports"):
        print("Upload successful!")
    else:
        print("Upload failed!")

    # Clean up
    if os.path.exists('existing_bat.csv'):
        os.remove('existing_bat.csv')
        print("Cleaned up temporary files")

    print("\n" + "=" * 60)
    print("BAT SCRAPER COMPLETED SUCCESSFULLY")
    print(f"Timestamp: {datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("=" * 60)

if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="BaT Auction Scraper")
    parser.add_argument("--start-date", metavar="YYYY-MM-DD", default=None,
                        help="Filter auctions ending on or after this date (backfill mode)")
    parser.add_argument("--end-date", metavar="YYYY-MM-DD", default=None,
                        help="Filter auctions ending on or before this date (backfill mode)")
    parser.add_argument("--max-auctions", type=int, default=MAX_AUCTIONS,
                        help=f"Max auctions to collect (default: {MAX_AUCTIONS})")
    parser.add_argument("--rescrape-urls", metavar="URL", nargs="+", default=None,
                        help="Repair mode: re-scrape these listing URLs even if already "
                             "in bat.csv (replaces their rows and re-pushes to the "
                             "canonical store). Use when BaT changed a result after "
                             "the first scrape.")
    args = parser.parse_args()
    run_scraper(start_date=args.start_date, end_date=args.end_date,
                max_auctions=args.max_auctions, rescrape_urls=args.rescrape_urls)
