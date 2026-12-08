"""
make_nifty50_constituents.py - run this ONCE on your own computer (not on GitHub Actions) and commit the result.

NSE blocks many cloud/datacenter IPs, so GitHub's runner may not be able to read NSE's free-float data.
From your home internet it normally works. It writes nifty50_constituents.csv with the free-float shares of
all 50 stocks. Commit that file to the repo root: fyers_nifty_synth.py will use it and never overwrite it.
Free-float shares change only when NSE rebalances (March / September) or on corporate actions, so re-run
this then.

    pip install requests
    python make_nifty50_constituents.py
"""
import csv
import sys

import requests

URL = "https://www.nseindia.com/api/equity-stockIndices?index=NIFTY%2050"
H = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) "
                   "Chrome/124.0 Safari/537.36",
     "Accept": "application/json,*/*", "Accept-Language": "en-US,en;q=0.9"}


def f(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return 0.0


s = requests.Session()
s.headers.update(H)
s.get("https://www.nseindia.com/", timeout=20)
r = s.get(URL, timeout=30, headers={"Referer": "https://www.nseindia.com/market-data/live-equity-market"})
r.raise_for_status()
rows, idx = [], 0.0
for d in r.json().get("data", []):
    sym = (d.get("symbol") or "").strip().upper()
    if sym in ("NIFTY 50", "NIFTY50"):
        idx = f(d.get("last")) or f(d.get("lastPrice"))
        continue
    ffmc, px = f(d.get("ffmc")), f(d.get("lastPrice"))
    if sym and ffmc > 0 and px > 0:
        rows.append((sym, ffmc / px, ffmc))
if len(rows) < 45 or idx <= 0:
    sys.exit(f"Incomplete data from NSE ({len(rows)} stocks, index {idx}). Try again in a minute.")
rows.sort()
with open("nifty50_constituents.csv", "w", newline="", encoding="utf-8") as fh:
    w = csv.writer(fh)
    w.writerow(["symbol", "free_float_shares"])
    for sym, ffs, _ in rows:
        w.writerow([sym, f"{ffs:.3f}"])
print(f"Wrote nifty50_constituents.csv with {len(rows)} stocks. Divisor implied by this snapshot: "
      f"{sum(x[2] for x in rows) / idx:,.4f}")
print("If a symbol is named differently on Fyers, add a 'fyers_symbol' column (e.g. NSE:M&M-EQ) for that row.")
