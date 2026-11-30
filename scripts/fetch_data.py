import csv
import io
import json
import os
import sqlite3
import time
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from curl_cffi import requests as cffi_requests

IST = ZoneInfo("Asia/Kolkata")
NOW_IST = datetime.now(IST)

DATA_DIR = "data"
PUBLIC_DIR = "public"
os.makedirs(DATA_DIR, exist_ok=True)
os.makedirs(PUBLIC_DIR, exist_ok=True)

CASH_CSV = os.path.join(DATA_DIR, "fii_dii_cash.csv")
PARTICIPANT_CSV = os.path.join(DATA_DIR, "participant_oi.csv")
DB_PATH = os.path.join(PUBLIC_DIR, "market_intel.sqlite")
STATUS_PATH = os.path.join(PUBLIC_DIR, "status.json")
INDEX_PATH = os.path.join(PUBLIC_DIR, "index.html")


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
            csv.writer(f).writerow([
                "trade_date", "fii_buy", "fii_sell", "fii_net",
                "dii_buy", "dii_sell", "dii_net", "source_type",
            ])

    if not os.path.exists(PARTICIPANT_CSV):
        with open(PARTICIPANT_CSV, "w", newline="", encoding="utf-8") as f:
            csv.writer(f).writerow([
                "trade_date", "participant_type",
                "fut_idx_long", "fut_idx_short", "fut_stk_long", "fut_stk_short",
                "opt_idx_call_long", "opt_idx_put_long", "opt_idx_call_short", "opt_idx_put_short",
                "opt_stk_call_long", "opt_stk_put_long", "opt_stk_call_short", "opt_stk_put_short",
            ])


def fetch_nse_participant_oi():
    """Fetch official NSE fao_participant_oi CSV for the last 7 calendar days if missing."""
    existing_dates = set()
    rows_all = []
    with open(PARTICIPANT_CSV, "r", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            existing_dates.add(r["trade_date"])
            rows_all.append(r)

    session = cffi_requests.Session(impersonate="chrome")
    added_days = 0
    errors = []

    for offset in range(0, 8):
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
                continue  # Holiday or report not published yet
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
    """Fetch latest daily FII/DII Cash from official NSE API."""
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
            return 0, f"HTTP {resp.status_code} (NSE block or unavailable)"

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


def build_sqlite(p_msg, c_msg):
    if os.path.exists(DB_PATH):
        os.remove(DB_PATH)

    conn = sqlite3.connect(DB_PATH)
    conn.executescript("""
        CREATE TABLE fii_dii_cash (
            trade_date TEXT PRIMARY KEY,
            fii_buy REAL, fii_sell REAL, fii_net REAL,
            dii_buy REAL, dii_sell REAL, dii_net REAL,
            source_type TEXT
        );
        CREATE TABLE participant_oi (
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
        CREATE TABLE sync_logs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            module TEXT,
            message TEXT,
            ran_at TEXT
        );
    """)

    with open(CASH_CSV, "r", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            conn.execute(
                "INSERT OR REPLACE INTO fii_dii_cash VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    r["trade_date"], safe_float(r["fii_buy"]), safe_float(r["fii_sell"]),
                    safe_float(r["fii_net"]), safe_float(r["dii_buy"]), safe_float(r["dii_sell"]),
                    safe_float(r["dii_net"]), r.get("source_type") or "NSE_CSV",
                ),
            )

    with open(PARTICIPANT_CSV, "r", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            conn.execute(
                "INSERT OR REPLACE INTO participant_oi VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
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

    ts = NOW_IST.strftime("%Y-%m-%d %H:%M:%S IST")
    conn.execute("INSERT INTO sync_logs (module, message, ran_at) VALUES ('PARTICIPANT_OI', ?, ?)", (p_msg, ts))
    conn.execute("INSERT INTO sync_logs (module, message, ran_at) VALUES ('FII_DII_CASH', ?, ?)", (c_msg, ts))
    conn.commit()
    conn.execute("VACUUM")

    counts = {
        "fii_dii_cash_days": conn.execute("SELECT COUNT(*) FROM fii_dii_cash").fetchone()[0],
        "participant_oi_rows": conn.execute("SELECT COUNT(*) FROM participant_oi").fetchone()[0],
        "latest_participant_date": conn.execute("SELECT MAX(trade_date) FROM participant_oi").fetchone()[0],
        "latest_cash_date": conn.execute("SELECT MAX(trade_date) FROM fii_dii_cash").fetchone()[0],
    }
    conn.close()
    return counts


def main():
    ensure_csv_files()

    p_added, p_err = fetch_nse_participant_oi()
    p_msg = f"Added {p_added} day(s)." + (f" Errors: {'; '.join(p_err)}" if p_err else "")
    print(f"[PARTICIPANT_OI] {p_msg}")

    c_added, c_msg = fetch_nse_fii_dii_cash()
    print(f"[FII_DII_CASH] {c_msg}")

    counts = build_sqlite(p_msg, c_msg)
    updated_at = NOW_IST.strftime("%Y-%m-%d %H:%M:%S IST")
    size_kb = round(os.path.getsize(DB_PATH) / 1024, 2)

    status = {
        "updated_at_ist": updated_at,
        "db_file": "market_intel.sqlite",
        "db_size_kb": size_kb,
        "counts": counts,
        "last_run": {"participant_oi": p_msg, "fii_dii_cash": c_msg},
    }
    with open(STATUS_PATH, "w", encoding="utf-8") as f:
        json.dump(status, f, indent=2)

    html = f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Market Intel FII/DII SQLite Feed</title>
<style>body{{background:#111110;color:#F2F2EE;font-family:system-ui,sans-serif;padding:24px;line-height:1.6}}
a{{color:#D97706}}pre{{background:#1A1A18;border:1px solid #2E2E2A;padding:16px;border-radius:8px;overflow:auto}}</style>
</head><body>
<h2>FII/DII SQLite Data Feed (Active)</h2>
<p>Last Updated: <strong>{updated_at}</strong> | Size: <strong>{size_kb} KB</strong></p>
<p><a href="./market_intel.sqlite">Download market_intel.sqlite</a> &nbsp;|&nbsp; <a href="./status.json">View status.json</a></p>
<pre>{json.dumps(status, indent=2)}</pre>
</body></html>"""
    with open(INDEX_PATH, "w", encoding="utf-8") as f:
        f.write(html)

    print("Build complete:", status)


if __name__ == "__main__":
    main()
 
