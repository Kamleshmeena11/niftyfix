"""
make_nifty50_constituents.py - writes nifty50_constituents.csv (free-float shares of the 50 stocks).

Run it on your own computer if the GitHub runner cannot read NSE's free-float data, then commit the file to the
repo root next to collector.py. It needs fyers_nifty_synth.py in the same folder.

    pip install requests
    python make_nifty50_constituents.py

It tries NSE's bulk route first and, if that is refused, asks NSE for each stock separately (about 30 seconds).
Re-run it after NSE's March / September rebalancing or a corporate action that changes share counts.
"""
import sys

import fyers_nifty_synth as n

if n.build_manual_file():
    print("Now commit nifty50_constituents.csv to the repo root.")
    print("If a symbol is named differently on Fyers, add a 'fyers_symbol' column (e.g. NSE:M&M-EQ) for that row.")
    sys.exit(0)
print("Could not read NSE's data:", n.FAIL_REASON or "unknown reason")
sys.exit(1)
