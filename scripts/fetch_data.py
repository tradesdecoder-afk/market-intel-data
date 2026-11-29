import csv
import hashlib
import io
import json
import os
import sqlite3
import time
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import feedparser
from curl_cffi import requests as cffi_requests

IST = ZoneInfo("Asia/Kolkata")
NOW_IST = datetime.now(IST)

DATA_DIR = "data"
PUBLIC_DIR = "public"
os.makedirs(DATA_DIR, exist_ok=True)
os.makedirs(PUBLIC_DIR, exist_ok=True)

CASH_CSV = os.path.join(DATA_DIR, "fii_dii_cash.csv")
PARTICIPANT_CSV = os.path.join(DATA_DIR, "participant_oi.csv")
INDIA_EVENTS_CSV = os.path.join(DATA_DIR, "india_macro_events.csv")
DB_PATH = os.path.join(PUBLIC_DIR, "market_intel.sqlite")
STATUS_PATH = os.path.join(PUBLIC_DIR, "status.json")

RSS_FEEDS = [
    ("Livemint Markets", "https://www.livemint.com/rss/markets", "Markets"),
    ("Economic Times Markets", "https://economictimes.indiatimes.com/markets/rssfeeds/1977021501.cms", "Markets"),
    ("RBI Press Releases", "https://www.rbi.org.in/pressreleases_rss.xml", "Official/Macro"),
    ("Economic Times Economy", "https://economictimes.indiatimes.com/news/economy/rssfeeds/1373380680.cms", "Macro"),
    ("Livemint Economy", "https://www.livemint.com/rss/economy", "Macro"),
]

TAG_KEYWORDS = [
    "NIFTY", "BANKNIFTY", "SENSEX", "RBI", "FED", "FOMC",
    "CPI", "WPI", "GDP", "PMI", "CRUDE", "USD", "RUPEE",
    "FII", "DII", "SEBI", "EXPIRY", "INFLATION", "REPO",
]

DEFAULT_INDIA_EVENTS = [
    ("IN-2026-11-30-GDP", "IN", "2026-11-30", "16:00", "India Real GDP Growth & IIP", "GROWTH_GDP", "HIGH", "", "", "", "MOSPI"),
    ("IN-2026-12-01-MPMI", "IN", "2026-12-01", "10:30", "India HSBC Manufacturing PMI", "JOBS_PMI", "HIGH", "", "", "", "S&P/HSBC"),
    ("IN-2026-12-03-SPMI", "IN", "2026-12-03", "10:30", "India HSBC Services PMI", "JOBS_PMI", "HIGH", "", "", "", "S&P/HSBC"),
    ("IN-2026-12-04-RBI", "IN", "2026-12-04", "10:00", "RBI MPC Repo Rate Decision", "CENTRAL_BANK", "HIGH", "", "", "", "RBI"),
    ("IN-2026-12-04-FX", "IN", "2026-12-04", "17:00", "India Foreign Exchange Reserves", "LIQUIDITY_FX", "MEDIUM", "", "", "", "RBI"),
    ("IN-2026-12-12-CPI", "IN", "2026-12-12", "16:00", "India CPI Inflation YoY", "INFLATION", "HIGH", "", "", "", "MOSPI"),
    ("IN-2026-12-14-WPI", "IN", "2026-12-14", "12:00", "India WPI Inflation YoY", "INFLATION", "MEDIUM", "", "", "", "DPIIT"),
    ("IN-2026-12-15-TRADE", "IN", "2026-12-15", "16:00", "India Merchandise Trade Balance", "LIQUIDITY_FX", "MEDIUM", "", "", "", "Commerce"),
    ("IN-2027-02-05-RBI", "IN", "2027-02-05", "10:00", "RBI MPC Repo Rate Decision", "CENTRAL_BANK", "HIGH", "", "", "", "RBI"),
]


def safe_float(val):
    try:
        return float(str(val).replace(",", "").strip())
    except Exception:
        return 0.0


def safe_int(val):
    try:
        return int(float(str(val).replace(",", "").strip()))
    except Exception:
        return 0


def ensure_csv_files():
    if not os.path.exists(CASH_CSV):
        with open(CASH_CSV, "w", newline="", encoding="utf-8") as f:
            csv.writer(f).writerow(["trade_date", "fii_buy", "fii_sell", "fii_net", "dii_buy", "dii_sell", "dii_net", "source_type"])

    if not os.path.exists(PARTICIPANT_CSV):
        with open(PARTICIPANT_CSV, "w", newline="", encoding="utf-8") as f:
            csv.writer(f).writerow([
                "trade_date", "participant_type",
                "fut_idx_long", "fut_idx_short", "fut_stk_long", "fut_stk_short",
                "opt_idx_call_long", "opt_idx_put_long", "opt_idx_call_short", "opt_idx_put_short",
                "opt_stk_call_long", "opt_stk_put_long", "opt_stk_call_short", "opt_stk_put_short",
            ])

    if not os.path.exists(INDIA_EVENTS_CSV):
        with open(INDIA_EVENTS_CSV, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(["event_key", "country", "event_date", "event_time_ist", "title", "category", "impact", "actual", "forecast", "previous", "source"])
            writer.writerows(DEFAULT_INDIA_EVENTS)


def download_existing_db():
    """Preserve rolling 30-day news & past US events from live GitHub Pages DB if available."""
    pages_url = os.environ.get("PAGES_DB_URL", "").strip()
    if not pages_url:
        return
    try:
        resp = cffi_requests.get(pages_url, timeout=20, impersonate="chrome")
        if resp.status_code == 200 and resp.content[:16] == b"SQLite format 3\x00":
            with open(DB_PATH, "wb") as f:
                f.write(resp.content)
            print("Loaded existing SQLite DB from GitHub Pages.")
    except Exception as e:
        print(f"Starting fresh SQLite DB (previous not fetched): {e}")


def init_db(conn):
    cur = conn.cursor()
    cur.executescript("""
        CREATE TABLE IF NOT EXISTS fii_dii_cash (
            trade_date TEXT PRIMARY KEY,
            fii_buy REAL, fii_sell REAL, fii_net REAL,
            dii_buy REAL, dii_sell REAL, dii_net REAL,
            source_type TEXT
        );
        CREATE TABLE IF NOT EXISTS participant_oi (
            trade_date TEXT,
            participant_type TEXT,
            fut_idx_long INTEGER, fut_idx_short INTEGER,
            fut_stk_long INTEGER, fut_stk_short INTEGER,
            opt_idx_call_long INTEGER, opt_idx_put_long INTEGER,
            opt_idx_call_short INTEGER, opt_idx_put_short INTEGER,
            opt_stk_call_long INTEGER, opt_stk_put_long INTEGER,
            opt_stk_call_short INTEGER, opt_stk_put_short INTEGER,
            PRIMARY KEY (trade_date, participant_type)
        );
        CREATE TABLE IF NOT EXISTS news_items (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            url_hash TEXT UNIQUE,
            published_at TEXT,
            source TEXT,
            category TEXT,
            title TEXT,
            summary TEXT,
            url TEXT,
            tags_json TEXT
        );
        CREATE TABLE IF NOT EXISTS market_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            event_key TEXT UNIQUE,
            country TEXT,
            event_date TEXT,
            event_time_ist TEXT,
            title TEXT,
            category TEXT,
            impact TEXT,
            actual TEXT,
            forecast TEXT,
            previous TEXT,
            source TEXT
        );
        CREATE TABLE IF NOT EXISTS rss_feeds (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT,
            url TEXT UNIQUE,
            category TEXT,
            enabled INTEGER DEFAULT 1
        );
        CREATE TABLE IF NOT EXISTS sync_logs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            module TEXT,
            status TEXT,
            records_added INTEGER,
            message TEXT,
            ran_at TEXT
        );
    """)
    for name, url, cat in RSS_FEEDS:
        cur.execute(
            "INSERT OR IGNORE INTO rss_feeds (name, url, category, enabled) VALUES (?, ?, ?, 1)",
            (name, url, cat),
        )
    conn.commit()


def log_sync(conn, module, status, count, message):
    conn.execute(
        "INSERT INTO sync_logs (module, status, records_added, message, ran_at) VALUES (?, ?, ?, ?, ?)",
        (module, status, count, message, NOW_IST.strftime("%Y-%m-%d %H:%M:%S IST")),
    )
    conn.commit()


def fetch_news(conn):
    added = 0
    errors = []
    for name, url, category in RSS_FEEDS:
        try:
            resp = cffi_requests.get(url, timeout=20, impersonate="chrome")
            if resp.status_code != 200:
                errors.append(f"{name}: HTTP {resp.status_code}")
                continue
            feed = feedparser.parse(resp.text)
            for entry in feed.entries[:30]:
                title = (entry.get("title") or "").strip()
                link = (entry.get("link") or "").strip()
                if not title or not link:
                    continue
                url_hash = hashlib.sha256(link.encode("utf-8")).hexdigest()[:24]
                summary = (entry.get("summary") or "")[:300].strip()

                published_at = NOW_IST.isoformat()
                if entry.get("published_parsed"):
                    try:
                        dt = datetime(*entry.published_parsed[:6], tzinfo=ZoneInfo("UTC")).astimezone(IST)
                        published_at = dt.isoformat()
                    except Exception:
                        pass

                upper_text = f"{title} {summary}".upper()
                tags = [kw for kw in TAG_KEYWORDS if kw in upper_text]

                cur = conn.execute(
                    """INSERT OR IGNORE INTO news_items
                       (url_hash, published_at, source, category, title, summary, url, tags_json)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                    (url_hash, published_at, name, category, title, summary, link, json.dumps(tags)),
                )
                if cur.rowcount > 0:
                    added += 1
        except Exception as e:
            errors.append(f"{name}: {str(e)[:60]}")

    # Auto-prune news older than 30 days
    cutoff = (NOW_IST - timedelta(days=30)).isoformat()
    conn.execute("DELETE FROM news_items WHERE published_at < ?", (cutoff,))
    conn.commit()
    status = "OK" if not errors else "PARTIAL"
    msg = f"Fetched {added} new items." + (f" Issues: {'; '.join(errors)}" if errors else "")
    log_sync(conn, "NEWS", status, added, msg)
    print(f"[NEWS] {msg}")


def fetch_us_macro_events(conn):
    """Fetch strictly US (USD) macro events from Forex Factory weekly JSON -> IST."""
    url = "https://nfs.faireconomy.media/ff_calendar_thisweek.json"
    added = 0
    try:
        resp = cffi_requests.get(url, timeout=20, impersonate="chrome")
        if resp.status_code != 200:
            log_sync(conn, "US_EVENTS", "SKIPPED", 0, f"HTTP {resp.status_code}")
            return
        items = resp.json()
        for item in items:
            if item.get("country") != "USD":
                continue
            raw_date = item.get("date", "")
            title = (item.get("title") or "").strip()
            if not raw_date or not title:
                continue
            dt_ist = datetime.fromisoformat(raw_date.replace("Z", "+00:00")).astimezone(IST)
            event_date = dt_ist.strftime("%Y-%m-%d")
            event_time = dt_ist.strftime("%H:%M")

            raw_impact = (item.get("impact") or "Low").upper()
            impact = "HIGH" if "HIGH" in raw_impact else ("MEDIUM" if "MED" in raw_impact else "LOW")
            category = "HOLIDAY" if "HOLIDAY" in raw_impact else (
                "CENTRAL_BANK" if any(k in title.upper() for k in ["FOMC", "FED", "POWELL", "RATE"]) else
                "INFLATION" if any(k in title.upper() for k in ["CPI", "PCE", "PPI", "INFLATION"]) else
                "GROWTH_GDP" if "GDP" in title.upper() else "JOBS_PMI"
            )
            event_key = f"US-{event_date}-{hashlib.md5(title.encode()).hexdigest()[:10]}"
            conn.execute(
                """INSERT INTO market_events
                   (event_key, country, event_date, event_time_ist, title, category, impact, actual, forecast, previous, source)
                   VALUES (?, 'US', ?, ?, ?, ?, ?, ?, ?, ?, 'ForexFactory')
                   ON CONFLICT(event_key) DO UPDATE SET
                   event_time_ist=excluded.event_time_ist, impact=excluded.impact,
                   forecast=excluded.forecast, previous=excluded.previous""",
                (
                    event_key, event_date, event_time, title, category, impact,
                    item.get("actual", "") or "", item.get("forecast", "") or "", item.get("previous", "") or "",
                ),
            )
            added += 1
        conn.commit()
        log_sync(conn, "US_EVENTS", "OK", added, f"Synced {added} US macro events.")
        print(f"[US_EVENTS] Synced {added} US macro events.")
    except Exception as e:
        log_sync(conn, "US_EVENTS", "ERROR", 0, str(e)[:120])
        print(f"[US_EVENTS] Error: {e}")


def fetch_nse_participant_oi():
    """Fetch official NSE fao_participant_oi CSV for the last 5 calendar days if missing."""
    existing_dates = set()
    rows_all = []
    with open(PARTICIPANT_CSV, "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for r in reader:
            existing_dates.add(r["trade_date"])
            rows_all.append(r)

    session = cffi_requests.Session(impersonate="chrome")
    added_days = 0
    errors = []

    for offset in range(0, 6):
        dt = NOW_IST - timedelta(days=offset)
        if dt.weekday() >= 5:
            continue
        iso_date = dt.strftime("%Y-%m-%d")
        if iso_date in existing_dates:
            continue

        ddmmyyyy = dt.strftime("%d%m%Y")
        url = f"https://nsearchives.nseindia.com/content/nsccl/fao_participant_oi_{ddmmyyyy}.csv"
        try:
            resp = session.get(
                url,
                headers={"Referer": "https://www.nseindia.com/all-reports-derivatives"},
                timeout=20,
            )
            if resp.status_code == 404:
                continue  # Holiday or not published yet
            if resp.status_code != 200:
                errors.append(f"{iso_date}: HTTP {resp.status_code}")
                continue

            text_lines = [line for line in resp.text.splitlines() if line.strip()]
            header_idx = next((i for i, ln in enumerate(text_lines) if "Client Type" in ln), None)
            if header_idx is None:
                continue

            parsed_reader = csv.reader(io.StringIO("\n".join(text_lines[header_idx + 1:])))
            day_rows = []
            for cols in parsed_reader:
                if len(cols) < 13:
                    continue
                p_type = cols[0].strip().upper()
                if p_type not in ("CLIENT", "DII", "FII", "PRO"):
                    continue
                day_rows.append({
                    "trade_date": iso_date,
                    "participant_type": p_type,
                    "fut_idx_long": safe_int(cols[1]),
                    "fut_idx_short": safe_int(cols[2]),
                    "fut_stk_long": safe_int(cols[3]),
                    "fut_stk_short": safe_int(cols[4]),
                    "opt_idx_call_long": safe_int(cols[5]),
                    "opt_idx_put_long": safe_int(cols[6]),
                    "opt_idx_call_short": safe_int(cols[7]),
                    "opt_idx_put_short": safe_int(cols[8]),
                    "opt_stk_call_long": safe_int(cols[9]),
                    "opt_stk_put_long": safe_int(cols[10]),
                    "opt_stk_call_short": safe_int(cols[11]),
                    "opt_stk_put_short": safe_int(cols[12]),
                })

            if len(day_rows) == 4:
                rows_all.extend(day_rows)
                existing_dates.add(iso_date)
                added_days += 1
            time.sleep(1.0)
        except Exception as e:
            errors.append(f"{iso_date}: {str(e)[:60]}")

    if added_days > 0:
        rows_all.sort(key=lambda x: (x["trade_date"], x["participant_type"]))
        fieldnames = list(rows_all[0].keys())
        with open(PARTICIPANT_CSV, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(rows_all)

    return added_days, errors


def fetch_nse_fii_dii_cash():
    """Fetch latest daily FII/DII Cash from NSE official API."""
    existing = {}
    with open(CASH_CSV, "r", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            existing[r["trade_date"]] = r

    session = cffi_requests.Session(impersonate="chrome")
    try:
        session.get("https://www.nseindia.com/reports/fii-dii", timeout=20)
        time.sleep(1.5)
        resp = session.get(
            "https://www.nseindia.com/api/fiidiiTradeReact",
            headers={
                "Referer": "https://www.nseindia.com/reports/fii-dii",
                "Accept": "application/json",
            },
            timeout=20,
        )
        if resp.status_code != 200:
            return 0, f"HTTP {resp.status_code} (NSE datacenter IP block or unavailable)"

        payload = resp.json()
        fii_row = next((x for x in payload if "FII" in str(x.get("category", "")).upper()), None)
        dii_row = next((x for x in payload if "DII" in str(x.get("category", "")).upper()), None)
        if not fii_row or not dii_row:
            return 0, "Unexpected NSE JSON structure"

        raw_dt = str(fii_row.get("date", "")).strip()
        trade_date = datetime.strptime(raw_dt, "%d-%b-%Y").strftime("%Y-%m-%d")

        if trade_date in existing:
            return 0, f"Already up to date ({trade_date})"

        existing[trade_date] = {
            "trade_date": trade_date,
            "fii_buy": safe_float(fii_row.get("buyValue")),
            "fii_sell": safe_float(fii_row.get("sellValue")),
            "fii_net": safe_float(fii_row.get("netValue")),
            "dii_buy": safe_float(dii_row.get("buyValue")),
            "dii_sell": safe_float(dii_row.get("sellValue")),
            "dii_net": safe_float(dii_row.get("netValue")),
            "source_type": "NSE_AUTO",
        }
        sorted_rows = [existing[k] for k in sorted(existing.keys())]
        with open(CASH_CSV, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=list(sorted_rows[0].keys()))
            writer.writeheader()
            writer.writerows(sorted_rows)
        return 1, f"Added FII/DII Cash for {trade_date}"
    except Exception as e:
        return 0, str(e)[:120]


def load_permanent_csvs_to_sqlite(conn):
    with open(CASH_CSV, "r", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            conn.execute(
                """INSERT OR REPLACE INTO fii_dii_cash
                   (trade_date, fii_buy, fii_sell, fii_net, dii_buy, dii_sell, dii_net, source_type)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    r["trade_date"], safe_float(r["fii_buy"]), safe_float(r["fii_sell"]),
                    safe_float(r["fii_net"]), safe_float(r["dii_buy"]), safe_float(r["dii_sell"]),
                    safe_float(r["dii_net"]), r.get("source_type") or "NSE_CSV",
                ),
            )

    with open(PARTICIPANT_CSV, "r", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            conn.execute(
                """INSERT OR REPLACE INTO participant_oi VALUES
                   (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    r["trade_date"], r["participant_type"],
                    safe_int(r["fut_idx_long"]), safe_int(r["fut_idx_short"]),
                    safe_int(r["fut_stk_long"]), safe_int(r["fut_stk_short"]),
                    safe_int(r["opt_idx_call_long"]), safe_int(r["opt_idx_put_long"]),
                    safe_int(r["opt_idx_call_short"]), safe_int(r["opt_idx_put_short"]),
                    safe_int(r["opt_stk_call_long"]), safe_int(r["opt_stk_put_long"]),
                    safe_int(r["opt_stk_call_short"]), safe_int(r["opt_stk_put_short"]),
                ),
            )

    with open(INDIA_EVENTS_CSV, "r", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            conn.execute(
                """INSERT OR REPLACE INTO market_events
                   (event_key, country, event_date, event_time_ist, title, category, impact, actual, forecast, previous, source)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    r["event_key"], r["country"], r["event_date"], r["event_time_ist"],
                    r["title"], r["category"], r["impact"],
                    r.get("actual", ""), r.get("forecast", ""), r.get("previous", ""), r.get("source", "OFFICIAL"),
                ),
            )
    conn.commit()


def main():
    ensure_csv_files()
    download_existing_db()

    conn = sqlite3.connect(DB_PATH)
    init_db(conn)

    # 1. Always fetch fresh multi-website news
    fetch_news(conn)

    # 2. Fetch US Macro Events every 3 hours or on manual run (respects rate limits)
    is_manual = os.environ.get("GITHUB_EVENT_NAME") == "workflow_dispatch"
    if is_manual or (NOW_IST.hour % 3 == 0):
        fetch_us_macro_events(conn)

    # 3. Fetch NSE FII/DII Cash & Participant OI (on manual run or evenings IST)
    if is_manual or (NOW_IST.weekday() < 5 and NOW_IST.hour >= 18):
        p_added, p_err = fetch_nse_participant_oi()
        log_sync(conn, "PARTICIPANT_OI", "OK" if not p_err else "PARTIAL", p_added, f"Added {p_added} day(s). {'; '.join(p_err)}")
        print(f"[PARTICIPANT_OI] Added {p_added} day(s). Errors: {p_err}")

        c_added, c_msg = fetch_nse_fii_dii_cash()
        log_sync(conn, "FII_DII_CASH", "OK" if "HTTP" not in c_msg else "WARN", c_added, c_msg)
        print(f"[FII_DII_CASH] {c_msg}")

    # 4. Rebuild permanent tables from CSVs & optimize SQLite
    load_permanent_csvs_to_sqlite(conn)
    conn.execute("VACUUM")

    counts = {
        "fii_dii_cash": conn.execute("SELECT COUNT(*) FROM fii_dii_cash").fetchone()[0],
        "participant_oi": conn.execute("SELECT COUNT(*) FROM participant_oi").fetchone()[0],
        "news_items": conn.execute("SELECT COUNT(*) FROM news_items").fetchone()[0],
        "market_events": conn.execute("SELECT COUNT(*) FROM market_events").fetchone()[0],
    }
    conn.close()

    with open(STATUS_PATH, "w", encoding="utf-8") as f:
        json.dump(
            {
                "updated_at_ist": NOW_IST.strftime("%Y-%m-%d %H:%M:%S IST"),
                "db_file": "market_intel.sqlite",
                "counts": counts,
            },
            f,
            indent=2,
        )
    print("Build complete:", counts)


if __name__ == "__main__":
    main()
