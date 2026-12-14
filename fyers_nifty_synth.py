"""
fyers_nifty_synth.py - Synthetic Nifty 50 index + rupee-turnover footprint, built from the 50 constituent
stock ticks that arrive on your EXISTING Fyers data socket (SymbolUpdate). No other feed, no extra thread:
on_tick() is called from the same websocket callback, so price and turnover come from the same tick.

    Synthetic Nifty = SUM(FreeFloatShares_i * LTP_i) / IndexDivisor
    Tick turnover   = LTQ * LTP
    LTP >= best ask -> Ask turnover | LTP <= best bid -> Bid turnover | else tick rule

Outputs (label "nifty50", separate from your Nifty FUTURES label "nifty"):
    data/nifty50/RawData.csv    Timestamp;Price;Bid;Ask;Volume   (Volume = turnover in rupees / TURNOVER_UNIT)
    data/nifty50/Footprint.csv  per trade: stock, ltp, ltq, side, turnover, cumulative ask/bid turnover, delta

FREE-FLOAT DATA when NSE blocks the GitHub runner (it does for many cloud IPs): save NSE's page from YOUR browser,
    https://www.nseindia.com/api/equity-stockIndices?index=NIFTY%2050   (open nseindia.com first, then this address)
and commit the saved text as  nifty50_snapshot.json  next to collector.py. Shares and divisor are derived from it
and no live NSE call is needed. Re-save it after NSE's March / September rebalancing.

Environment (all optional except the constituents file):
    NIFTY50_CONSTITUENTS_CSV  default "nifty50_constituents.csv", columns: symbol[,free_float_shares][,fyers_symbol]
                              If the file is missing it is built from NSE's live Nifty 50 data (free-float market cap per
                              stock -> shares, and the index divisor) and refreshed daily. A file you write yourself
                              (without a "source" column) is never overwritten.
                              symbol "RELIANCE" -> NSE:RELIANCE-EQ. Give fyers_symbol for odd names if needed.
    NIFTY50_DIVISOR           fixed NSE divisor. If unset it is calibrated automatically:
    NIFTY50_PREV_CLOSE          previous close of Nifty 50 (optional manual override). If unset, the previous close is
                              read from the NSE:NIFTY50-INDEX feed (prev_close_price) -> divisor from the stocks'
                              prev_close_price (best: all prices are from the same instant). Only if previous closes are
                              not available within NIFTY50_PC_WAIT_SECONDS, the first live index tick is used instead.
    NIFTY50_TURNOVER_UNIT     divide rupee turnover by this in RawData.csv (default 1)
    NIFTY50_OUTPUTS           default "synthetic,official" (both, saved in different folders); or just one of them
    NIFTY50_LABEL             folder/label of the SYNTHETIC rows, default "nifty50"
    NIFTY50_OFFICIAL_LABEL    folder/label of the OFFICIAL rows, default "nifty50_official"
    NIFTY50_DRIFT_WARN_PCT    warn when |synthetic - official| exceeds this % (default 0.05)
    NIFTY50_DRIFT_CHECK_SECONDS  how often the drift check runs (default 60)
    NIFTY50_DRIFT_STRIKES     consecutive bad checks before a warning is logged (default 3)
    NIFTY50_PC_WAIT_SECONDS   how long to wait for previous closes before using the live index (default 120)
"""
import csv
import json
import logging
import os
import time
from contextlib import ExitStack
from datetime import datetime
from zoneinfo import ZoneInfo

import requests

try:
    import numpy as np
except ImportError:          # numpy only needed for the learned-weights mode
    np = None

try:
    import github_tick_publisher as ghticks
except ImportError:
    ghticks = None

logger = logging.getLogger("nifty50_synth")
IST = ZoneInfo("Asia/Kolkata")

CONSTITUENTS_CSV = os.environ.get("NIFTY50_CONSTITUENTS_CSV", "nifty50_constituents.csv")
LABEL = os.environ.get("NIFTY50_LABEL", "nifty50")                              # SYNTHETIC price rows -> data/<LABEL>/
OFFICIAL_LABEL = os.environ.get("NIFTY50_OFFICIAL_LABEL", "nifty50_official")   # OFFICIAL price rows  -> data/<OFFICIAL_LABEL>/
FIXED_DIVISOR = float(os.environ.get("NIFTY50_DIVISOR", "0") or 0)
PREV_CLOSE = float(os.environ.get("NIFTY50_PREV_CLOSE", "0") or 0)
TURNOVER_UNIT = float(os.environ.get("NIFTY50_TURNOVER_UNIT", "1") or 1)
DRIFT_WARN_PCT = float(os.environ.get("NIFTY50_DRIFT_WARN_PCT", "0.05"))          # warn above this % difference
DRIFT_CHECK_SECONDS = int(os.environ.get("NIFTY50_DRIFT_CHECK_SECONDS", "60"))
DRIFT_STRIKES = int(os.environ.get("NIFTY50_DRIFT_STRIKES", "3"))                  # consecutive bad checks before warning
PC_WAIT_SECONDS = int(os.environ.get("NIFTY50_PC_WAIT_SECONDS", "120"))            # wait this long for previous closes
# Which outputs to write (comma list), default BOTH, each into its own folder / GitHub label:
#   synthetic -> data/<NIFTY50_LABEL>/          Price computed from the 50 stocks on every tick (same step as turnover)
#   official  -> data/<NIFTY50_OFFICIAL_LABEL>/ Price = live official Nifty 50 value (NSE:NIFTY50-INDEX), exact NSE price
# Both use the SAME turnover / buy-sell split / timestamps (built from the 50 stocks' trades); only the price differs.
# GitHub row format for the HTML chart: "raw" (default) = 5-column rows Timestamp;Price;Bid;Ask;Volume (works with
# the existing HTML; Volume = rupee turnover, ask-side and bid-side turnover as separate rows),
# "footprint" = 4-column Timestamp;Price;AskTurnover;BidTurnover. Local RawData.csv / Footprint.csv are not affected.
GH_FORMAT = os.environ.get("NIFTY50_GH_FORMAT", "raw").strip().lower()
_legacy = os.environ.get("NIFTY50_PRICE_MODE", "").strip().lower()      # old single-mode setting, still honoured
OUTPUTS = {x.strip().lower() for x in
           os.environ.get("NIFTY50_OUTPUTS", _legacy or "synthetic,official").split(",")
           if x.strip().lower() in ("synthetic", "official")} or {"synthetic", "official"}
INDEX_SYMBOL = "NSE:NIFTY50-INDEX"     # official value: output, comparison column, calibration / weight learning
BASE_DIR = "data"
RAW_HEADER = "Timestamp;Price;Bid;Ask;Volume"
FP_HEADER = "Timestamp;Index;Stock;LTP;LTQ;Side;Turnover;AskTurnoverCum;BidTurnoverCum;DeltaCum;SyntheticIdx;OfficialIdx"
MIN_SPREAD = 0.01


def _f(x, default=0.0) -> float:
    try:
        return float(x)
    except (TypeError, ValueError):
        return default


def _num(x) -> str:
    f = float(x)
    if f.is_integer():
        return str(int(f))
    return f"{f:.6f}".rstrip("0").rstrip(".")


NSE_LIST_URL = os.environ.get("NIFTY50_LIST_URL", "https://nsearchives.nseindia.com/content/indices/ind_nifty50list.csv")
NSE_API_URL = os.environ.get("NIFTY50_NSE_API_URL", "https://www.nseindia.com/api/equity-stockIndices?index=NIFTY%2050")
_NSE_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) "
                  "Chrome/124.0 Safari/537.36",
    "Accept": "application/json,text/csv,*/*", "Accept-Language": "en-US,en;q=0.9",
}
FAIL_REASON = ""      # last reason the NSE free-float data could not be read (shown by status())
SYN_OFF_REASON = ""   # why the synthetic output is off
SHARES_SOURCE = "committed/hand-made file"
SNAPSHOT_JSON = os.environ.get("NIFTY50_SNAPSHOT_JSON", "nifty50_snapshot.json")
SNAPSHOT_DIVISOR = 0.0   # set when a saved NSE snapshot is used: divisor = SUM(ffmc) / index value of that snapshot
HAS_FFS = True        # False when no free_float_shares are available -> synthetic price impossible
SEED_OK = False       # True only when the file was built from today's NSE snapshot (reference prices are current)
CSV_SOURCE_AUTO = "nse_api"        # bulk snapshot: seeds + divisor are exact and cached
CSV_SOURCE_QUOTE = "nse_quote"     # per-stock fallback: shares only, divisor is calibrated from the live index
AUTO_SOURCES = (CSV_SOURCE_AUTO, CSV_SOURCE_QUOTE)


def _today() -> str:
    return datetime.now(IST).strftime("%Y-%m-%d")


def _write_divisor_cache(divisor: float):
    d = os.path.join(BASE_DIR, LABEL)
    os.makedirs(d, exist_ok=True)
    with open(os.path.join(d, "divisor.json"), "w") as fh:
        json.dump({"date": _today(), "divisor": divisor}, fh)


def _pick(row: dict, keys) -> float:
    for k in keys:
        v = _f(row.get(k))
        if v > 0:
            return v
    return 0.0


def _parse_nse_rows(data):
    """NSE 'equity-stockIndices' rows -> ({symbol: (ffmc, last_price)}, index_value). Raises if incomplete."""
    idx_last, stocks = 0.0, {}
    for row in data:
        sym = (row.get("symbol") or "").strip().upper()
        if sym in ("NIFTY 50", "NIFTY50"):
            idx_last = _pick(row, ("last", "lastPrice", "ltp"))
            continue
        ffmc = _pick(row, ("ffmc", "freeFloatMarketCap", "ffmcap"))
        px = _pick(row, ("lastPrice", "last", "ltp"))
        if sym and ffmc > 0 and px > 0:
            stocks[sym] = (ffmc, px)
    if len(stocks) < 45 or idx_last <= 0:
        sample = sorted(data[1].keys()) if len(data) > 1 else None
        raise RuntimeError(f"NSE data incomplete: {len(stocks)} usable stocks of {len(data)} rows, "
                           f"index={idx_last}; fields of a stock row: {sample}")
    return stocks, idx_last


def _fetch_nse_snapshot():
    """One consistent snapshot of NSE's Nifty 50 data: each stock's free-float market cap (ffmc) and last
    price, plus the index value. From it:  free_float_shares = ffmc / last price
                                           divisor           = SUM(ffmc) / index value
    Needs NSE's website cookies, so it first loads the home page. Cloud IPs are sometimes blocked."""
    global FAIL_REASON
    try:
        sess = requests.Session()
        sess.headers.update(_NSE_HEADERS)
        sess.get("https://www.nseindia.com/", timeout=20)
        r = sess.get(NSE_API_URL, timeout=30, headers={"Referer": "https://www.nseindia.com/market-data/live-equity-market"})
        if r.status_code != 200:
            raise RuntimeError(f"NSE answered HTTP {r.status_code} (blocked for this IP?): {r.text[:120]!r}")
        try:
            data = r.json().get("data", [])
        except ValueError:
            raise RuntimeError(f"NSE did not return JSON (blocked?): {r.text[:120]!r}")
        stocks, idx_last = _parse_nse_rows(data)
        return stocks, idx_last
    except Exception as e:
        FAIL_REASON = str(e)
        logger.warning(f"Nifty50 synth: could not read NSE free-float data ({e}).")
        return None


def _save_snapshot_csv(stocks: dict, idx_last: float) -> float:
    with open(CONSTITUENTS_CSV, "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["symbol", "free_float_shares", "source", "ref_price"])
        for sym, (ffmc, px) in sorted(stocks.items()):
            w.writerow([sym, f"{ffmc / px:.3f}", CSV_SOURCE_AUTO, f"{px:.2f}"])
    divisor = sum(v[0] for v in stocks.values()) / idx_last
    _write_divisor_cache(divisor)
    logger.info(f"Nifty50 synth: free-float shares + divisor ({divisor:,.4f}) taken from NSE data "
                f"(index {idx_last}) -> {CONSTITUENTS_CSV}")
    return divisor


def _nifty50_symbols():
    """NSE's official constituent list (symbols only). This archive host normally answers cloud IPs."""
    global FAIL_REASON
    try:
        r = requests.get(NSE_LIST_URL, timeout=30, headers={**_NSE_HEADERS, "Referer": "https://www.nseindia.com/"})
        r.raise_for_status()
        syms = [(x.get("Symbol") or x.get("symbol") or "").strip().upper() for x in csv.DictReader(r.text.splitlines())]
        syms = [x for x in syms if x]
        if len(syms) < 45:
            raise RuntimeError(f"only {len(syms)} symbols in downloaded list")
        return syms
    except Exception as e:
        FAIL_REASON = FAIL_REASON or str(e)
        logger.warning(f"Nifty50 synth: could not download NSE constituents ({e}).")
        return None


def _download_symbols_only() -> bool:
    """Fallback: write the symbols-only list (no free-float shares)."""
    syms = _nifty50_symbols()
    if not syms:
        return False
    with open(CONSTITUENTS_CSV, "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["symbol", "free_float_shares", "source", "ref_price"])
        for x in syms:
            w.writerow([x, "", CSV_SOURCE_AUTO, ""])
    logger.info(f"Nifty50 synth: downloaded {len(syms)} constituents (symbols only) from NSE.")
    return True


def _fetch_nse_per_stock():
    """Second route when the bulk snapshot is refused: ask NSE for each stock (2 small calls per stock).
    free_float_shares = ffmc / last price. The UNIT of ffmc does not matter: it is the same for all 50 stocks and
    the divisor is calibrated from the previous closes / live index later, so a common scale cancels out."""
    global FAIL_REASON
    from urllib.parse import quote
    syms = _nifty50_symbols()
    if not syms:
        return None
    try:
        sess = requests.Session()
        sess.headers.update(_NSE_HEADERS)
        sess.get("https://www.nseindia.com/", timeout=20)
        ref = {"Referer": "https://www.nseindia.com/get-quotes/equity"}
        out = {}
        for sym in syms:
            q = quote(sym, safe="")
            r1 = sess.get(f"https://www.nseindia.com/api/quote-equity?symbol={q}", timeout=20, headers=ref)
            if r1.status_code != 200:
                raise RuntimeError(f"per-stock route answered HTTP {r1.status_code} for {sym} "
                                   f"(first 100 chars: {r1.text[:100]!r})")
            px = _f(((r1.json().get("priceInfo")) or {}).get("lastPrice"))
            r2 = sess.get(f"https://www.nseindia.com/api/quote-equity?symbol={q}&section=trade_info",
                          timeout=20, headers=ref)
            if r2.status_code != 200:
                raise RuntimeError(f"trade_info route answered HTTP {r2.status_code} for {sym}")
            ffmc = _f((((r2.json().get("marketDeptOrderBook")) or {}).get("tradeInfo") or {}).get("ffmc"))
            if px > 0 and ffmc > 0:
                out[sym] = (ffmc, px)
            time.sleep(0.25)
        if len(out) < 45:
            raise RuntimeError(f"per-stock data incomplete: {len(out)} usable stocks of {len(syms)}")
        return out
    except Exception as e:
        FAIL_REASON = (FAIL_REASON + " | " if FAIL_REASON else "") + f"per-stock route: {e}"
        logger.warning(f"Nifty50 synth: per-stock NSE route failed too ({e}).")
        return None


def _save_per_stock_csv(stocks: dict):
    with open(CONSTITUENTS_CSV, "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["symbol", "free_float_shares", "source", "ref_price"])
        for sym, (ffmc, px) in sorted(stocks.items()):
            w.writerow([sym, f"{ffmc / px:.3f}", CSV_SOURCE_QUOTE, f"{px:.2f}"])
    logger.info(f"Nifty50 synth: free-float shares of {len(stocks)} stocks read from NSE (per-stock route); "
                f"the divisor will be calibrated from previous closes / the live index.")


def build_manual_file() -> bool:
    """Used by make_nifty50_constituents.py: write nifty50_constituents.csv WITHOUT a 'source' column, so the
    collector treats it as hand-made and never overwrites it."""
    snap = _fetch_nse_snapshot()
    rows = None
    if snap:
        rows = {k: v for k, v in snap[0].items()}
    else:
        rows = _fetch_nse_per_stock()
    if not rows:
        return False
    with open("nifty50_constituents.csv", "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["symbol", "free_float_shares"])
        for sym, (ffmc, px) in sorted(rows.items()):
            w.writerow([sym, f"{ffmc / px:.3f}"])
    print(f"Wrote nifty50_constituents.csv with {len(rows)} stocks.")
    return True


def _auto_file_is_from_today() -> bool:
    try:
        with open(CONSTITUENTS_CSV, newline="", encoding="utf-8") as fh:
            first = next(csv.DictReader(fh), None)
        if not first or (first.get("source") or "").strip() != CSV_SOURCE_AUTO:     # seeds only for the bulk snapshot
            return False
        return datetime.fromtimestamp(os.path.getmtime(CONSTITUENTS_CSV), tz=IST).strftime("%Y-%m-%d") == _today()
    except Exception:
        return False


def _auto_file_needs_refresh() -> bool:
    """A file made by this script (source=nse_api) is refreshed daily; a hand-made file is never touched."""
    try:
        with open(CONSTITUENTS_CSV, newline="", encoding="utf-8") as fh:
            first = next(csv.DictReader(fh), None)
        if not first or (first.get("source") or "").strip() not in AUTO_SOURCES:
            return False
        file_day = datetime.fromtimestamp(os.path.getmtime(CONSTITUENTS_CSV), tz=IST).strftime("%Y-%m-%d")
        return file_day != _today()
    except Exception:
        return False


def _load_saved_snapshot():
    """A copy of NSE's live Nifty 50 page that YOU saved from your own browser (the GitHub runner is blocked by NSE).
    It holds, at one instant, every stock's free-float market cap and price plus the index value, so
        free_float_shares = ffmc / price      and      divisor = SUM(ffmc) / index value
    are both known without any live NSE call. They stay valid until NSE's next rebalancing / corporate action."""
    global FAIL_REASON, SNAPSHOT_DIVISOR, SHARES_SOURCE, HAS_FFS, SEED_OK
    if not os.path.isfile(SNAPSHOT_JSON):
        return None
    try:
        with open(SNAPSHOT_JSON, encoding="utf-8-sig") as fh:
            doc = json.load(fh)
        stocks, idx_last = _parse_nse_rows(doc.get("data", []))
    except Exception as e:
        FAIL_REASON = f"saved snapshot {SNAPSHOT_JSON} unusable: {e}"
        logger.warning(f"Nifty50 synth: {FAIL_REASON}")
        return None
    SNAPSHOT_DIVISOR = sum(v[0] for v in stocks.values()) / idx_last
    when = str(doc.get("timestamp") or datetime.fromtimestamp(os.path.getmtime(SNAPSHOT_JSON), tz=IST).strftime("%Y-%m-%d"))
    SHARES_SOURCE = f"saved NSE snapshot ({when})"
    HAS_FFS, SEED_OK = True, False
    return {f"NSE:{sym}-EQ": {"name": sym, "ffs": ffmc / px, "ref": 0.0} for sym, (ffmc, px) in stocks.items()}


def _load_constituents() -> dict:
    """{fyers_symbol: {"name", "ffs"}}. A saved snapshot wins; else the constituents file; else NSE live data."""
    global HAS_FFS, SEED_OK, SHARES_SOURCE
    saved = _load_saved_snapshot()
    if saved:
        return saved
    out = {}
    exists = os.path.isfile(CONSTITUENTS_CSV) and os.path.getsize(CONSTITUENTS_CSV) > 0
    if not exists or _auto_file_needs_refresh():
        snap = _fetch_nse_snapshot()
        per = None if snap else _fetch_nse_per_stock()
        if snap:
            _save_snapshot_csv(*snap)
        elif per:
            _save_per_stock_csv(per)
        elif not exists and not _download_symbols_only():
            logger.warning(f"Synthetic Nifty 50 disabled: {CONSTITUENTS_CSV} not found and the NSE download failed. "
                           f"Commit that file (columns: symbol,free_float_shares).")
            return out
    missing_ffs = False
    with open(CONSTITUENTS_CSV, newline="", encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            r = {k.strip().lower(): (v or "").strip() for k, v in r.items() if k}
            name = (r.get("symbol") or "").upper()
            if not name:
                continue
            fsym = r.get("fyers_symbol") or f"NSE:{name}-EQ"
            ffs = _f(r.get("free_float_shares") or r.get("free float shares") or r.get("freefloatshares")
                     or r.get("ffs"))
            if ffs <= 0:
                missing_ffs = True
                ffs = 1.0
            out[fsym] = {"name": name, "ffs": ffs, "ref": _f(r.get("ref_price"))}
            src = r.get("source", "")
            SHARES_SOURCE = {"nse_api": "today's NSE bulk snapshot",
                             "nse_quote": "NSE per-stock data"}.get(src, "committed/hand-made file")
    HAS_FFS = not missing_ffs
    SEED_OK = HAS_FFS and _auto_file_is_from_today()
    if len(out) != 50:
        logger.warning(f"Constituents file has {len(out)} stocks, expected 50.")
    return out


# =========================================================
# Learned weights (used when NO free-float data can be obtained from NSE)
# =========================================================
# The index is  I = SUM(k_i * P_i)  with fixed k_i = free_float_shares_i / divisor. Fyers delivers the official I
# every second and we hold all 50 prices at that instant, so k can be ESTIMATED by (ridge-)least squares from the
# stream of (prices, index) pairs. Written with relative prices x_i = P_i / p0_i, so c_i = k_i * p0_i is in index
# points. Normal equations (A, b) are kept and saved, so every day adds data and the estimate keeps improving.
# This is an ESTIMATE: it tracks the official value closely but is not NSE's own free-float data.
LEARN = os.environ.get("NIFTY50_LEARN", "true").strip().lower() not in ("0", "false", "no")
LEARN_MODE = False                                    # switched on in the wiring below when needed
LEARN_FILENAME = "learned_weights.json"
LEARN_FILE = os.path.join(BASE_DIR, LABEL, LEARN_FILENAME)
LEARN_MIN_SAMPLES = int(os.environ.get("NIFTY50_LEARN_MIN_SAMPLES", "600"))
LEARN_MAX_RMS_PCT = float(os.environ.get("NIFTY50_LEARN_MAX_RMS_PCT", "0.05"))   # accept fit if rms <= this % of index


class Learner:
    def __init__(self, syms):
        self.syms = list(syms)
        n = len(self.syms)
        self.p0 = np.zeros(n)
        self.A = np.zeros((n, n))
        self.b = np.zeros(n)
        self.n = 0
        self.sum_y = 0.0
        self.syy = 0.0
        self.c = None
        self.rms = None
        self.accepted = False
        self.last_solve = 0.0
        self.last_save = time.time()
        self.load()

    def load(self):
        try:
            with open(LEARN_FILE) as fh:
                d = json.load(fh)
            if d.get("syms") != self.syms:
                logger.warning("Nifty50 learn: saved weights are for a different stock list - starting fresh.")
                return
            self.p0, self.A, self.b = np.array(d["p0"]), np.array(d["A"]), np.array(d["b"])
            self.n, self.sum_y, self.syy = int(d["n"]), float(d["sum_y"]), float(d["syy"])
            if d.get("date") != _today():          # older days count a bit less (index rebalancing changes weights)
                self.A *= 0.8
                self.b *= 0.8
                self.n = int(self.n * 0.8)
                self.sum_y *= 0.8
                self.syy *= 0.8
            logger.info(f"Nifty50 learn: loaded {self.n} earlier samples from {LEARN_FILE}")
        except FileNotFoundError:
            pass
        except Exception as e:
            logger.warning(f"Nifty50 learn: could not read {LEARN_FILE} ({e}) - starting fresh.")

    def save(self):
        try:
            os.makedirs(os.path.dirname(LEARN_FILE), exist_ok=True)
            tmp = LEARN_FILE + ".tmp"
            with open(tmp, "w") as fh:
                json.dump({"syms": self.syms, "p0": self.p0.tolist(), "A": self.A.tolist(), "b": self.b.tolist(),
                           "n": self.n, "sum_y": self.sum_y, "syy": self.syy, "date": _today()}, fh)
            os.replace(tmp, LEARN_FILE)
        except Exception as e:
            logger.warning(f"Nifty50 learn: could not save weights ({e})")

    def add_sample(self, prices, y: float):
        if not (self.p0 > 0).all():
            self.p0 = prices.copy()
        x = prices / self.p0
        self.A += np.outer(x, x)
        self.b += y * x
        self.n += 1
        self.sum_y += y
        self.syy += y * y

    def solve(self) -> bool:
        if self.n < LEARN_MIN_SAMPLES:
            return False
        m = len(self.syms)
        y_mean = self.sum_y / self.n
        lam = 1e-7 * float(np.trace(self.A))              # tiny ridge toward equal weights: only keeps it solvable
        try:
            c = np.linalg.solve(self.A + lam * np.eye(m), self.b + lam * np.full(m, y_mean / m))
        except np.linalg.LinAlgError:
            return False
        c = np.clip(c, 0.0, None)
        sse = self.syy - 2 * float(c @ self.b) + float(c @ self.A @ c)
        self.rms = float(np.sqrt(max(sse, 0.0) / self.n))
        self.c = c
        self.accepted = self.rms <= LEARN_MAX_RMS_PCT / 100.0 * y_mean
        return self.accepted


class SyntheticNifty:
    def __init__(self, constituents: dict):
        self.c = constituents
        self.ltp = {s: 0.0 for s in constituents}
        self.prev_close = {s: 0.0 for s in constituents}
        self.cum_vol = {s: None for s in constituents}
        self.bid = {s: 0.0 for s in constituents}
        self.ask = {s: 0.0 for s in constituents}
        self.last_side = {s: 0 for s in constituents}
        self.seen = set()
        self.ticked = set()                # stocks that really sent a Fyers message (for diagnostics)
        self.weighted_sum = 0.0
        self.updates = 0
        self.index_ref = 0.0
        # Seed every stock with the price from the NSE snapshot (what NSE itself uses for a stock that has not
        # traded yet), so the synthetic index is valid from the first trade and never waits for all 50 stocks.
        if HAS_FFS and SEED_OK:
            for sym, v in constituents.items():
                if v.get("ref", 0) > 0:
                    self.ltp[sym] = v["ref"]
                    self.weighted_sum += v["ffs"] * v["ref"]
                    self.seen.add(sym)
        self.divisor = FIXED_DIVISOR or SNAPSHOT_DIVISOR or self._load_cached_divisor()
        # previous-close calibration + repeating drift check state
        self.index_prev_close = 0.0
        self.t0 = time.time()
        self._pc_checked = False
        self._last_drift_check = 0.0
        self._drift_bad = 0
        self._drift_ok_logged = False
        self.ask_turnover = 0.0
        self.bid_turnover = 0.0
        self.last_ts = (0, 0)
        self.rows = 0
        self.learner = Learner(list(constituents)) if (LEARN_MODE and np is not None) else None

    # ---------- learned weights ----------
    def _apply_learned(self):
        L = self.learner
        for i, sym in enumerate(L.syms):
            self.c[sym]["ffs"] = float(L.c[i] / L.p0[i])
        self.weighted_sum = sum(self.c[s]["ffs"] * self.ltp[s] for s in self.c)
        if not self.divisor:
            logger.info(f"Nifty50 learn: weights accepted from {L.n} samples, fit error {L.rms:.2f} index points rms "
                        f"- synthetic output starts now (approximate).")
        self.divisor = 1.0                           # the weights already include the divisor

    def _learn_step(self, y: float):
        L = self.learner
        if len(self.ticked) < len(self.c):
            return                                   # need a live price for every stock
        L.add_sample(np.array([self.ltp[s] for s in L.syms]), y)
        now = time.time()
        if now - L.last_solve >= 30:
            L.last_solve = now
            if L.solve():
                self._apply_learned()
        if now - L.last_save >= 300:
            L.last_save = now
            L.save()

    # ---------- divisor ----------
    def _cache_path(self):
        return os.path.join(BASE_DIR, LABEL, "divisor.json")

    def _load_cached_divisor(self) -> float:
        try:
            with open(self._cache_path()) as fh:
                d = json.load(fh)
            if d.get("date") == datetime.now(IST).strftime("%Y-%m-%d"):
                logger.info(f"Nifty50 synth: using cached divisor {d['divisor']}")
                return float(d["divisor"])
        except Exception:
            pass
        return 0.0

    def _save_divisor(self):
        os.makedirs(os.path.dirname(self._cache_path()), exist_ok=True)
        with open(self._cache_path(), "w") as fh:
            json.dump({"date": datetime.now(IST).strftime("%Y-%m-%d"), "divisor": self.divisor}, fh)

    def ready(self) -> bool:
        return len(self.seen) == len(self.c)

    def _prevclose_divisor(self) -> float:
        """Divisor from previous closes: every price is from the same instant, so no timing error.
        Index previous close = manual NIFTY50_PREV_CLOSE, else prev_close_price from the NSE:NIFTY50-INDEX feed."""
        ref = PREV_CLOSE or self.index_prev_close
        if ref > 0 and all(v > 0 for v in self.prev_close.values()):
            return sum(self.c[s]["ffs"] * self.prev_close[s] for s in self.c) / ref
        return 0.0

    def _try_calibrate(self):
        if not self.ready() or not HAS_FFS or LEARN_MODE:
            return
        pcd = self._prevclose_divisor()

        if self.divisor:
            # divisor already known (env / saved snapshot / cache): cross-check it once against previous closes
            if pcd and not self._pc_checked:
                self._pc_checked = True
                diff = (self.divisor - pcd) / pcd * 100
                if abs(diff) > DRIFT_WARN_PCT:
                    logger.warning(f"Nifty50 synth: divisor {self.divisor:,.4f} differs from the previous-close "
                                   f"divisor {pcd:,.4f} by {diff:+.3f}% - snapshot/cache may be stale "
                                   f"(rebalance or corporate action?).")
                else:
                    logger.info(f"Nifty50 synth: divisor cross-check vs previous closes OK ({diff:+.3f}%)")
            return

        if pcd:
            self.divisor = pcd
            logger.info(f"Nifty50 synth: divisor from previous closes = {self.divisor:.6f}")
        else:
            # Fallback: live index. Wait until all 50 stocks have really ticked (fresh prices),
            # or until PC_WAIT_SECONDS has passed.
            waited = (time.time() - self.t0) > PC_WAIT_SECONDS
            if self.index_ref > 0 and (len(self.ticked) == len(self.c) or waited):
                self.divisor = self.weighted_sum / self.index_ref
                logger.info(f"Nifty50 synth: divisor against live Nifty {self.index_ref} = {self.divisor:.6f} "
                            f"(previous closes not available)")
            else:
                return
        self._save_divisor()

    def index_price(self) -> float:
        return self.weighted_sum / self.divisor if self.divisor else 0.0

    # ---------- one Fyers SymbolUpdate ----------
    def on_tick(self, m: dict):
        sym = m.get("symbol")
        if sym == INDEX_SYMBOL:
            v = _f(m.get("ltp"))
            if v > 0:
                self.index_ref = v                    # always keep the latest official value
                if self.learner is not None:
                    self._learn_step(v)
            pcv = _f(m.get("prev_close_price"))
            if pcv > 0:
                self.index_prev_close = pcv
            self._try_calibrate()
            return
        if sym not in self.c:
            return
        px = _f(m.get("ltp"))
        if px <= 0:
            return

        pc = _f(m.get("prev_close_price"))
        if pc > 0:
            self.prev_close[sym] = pc
        b, a = _f(m.get("bid_price")), _f(m.get("ask_price"))
        if b > 0:
            self.bid[sym] = b
        if a > 0:
            self.ask[sym] = a

        self.ticked.add(sym)
        first = sym not in self.seen
        prev_px = self.ltp[sym]
        self.weighted_sum += self.c[sym]["ffs"] * (px - prev_px)     # O(1) index update, same step as the tick
        self.ltp[sym] = px
        self.seen.add(sym)
        self.updates += 1
        if self.updates % 20000 == 0:                                 # remove float drift
            self.weighted_sum = sum(self.c[s]["ffs"] * self.ltp[s] for s in self.c)
        self._try_calibrate()

        # a real trade = cumulative day volume went up (repeated snapshots are not trades)
        cv = m.get("vol_traded_today")
        if cv is None:
            return
        cv = _f(cv)
        pv = self.cum_vol[sym]
        self.cum_vol[sym] = cv
        if pv is None or first or cv < pv:
            return                                                    # baseline / reset / out-of-order
        dv = cv - pv
        if dv <= 0:
            return
        synth_ok = "synthetic" in OUTPUTS and HAS_FFS and self.ready() and self.divisor
        off_ok = "official" in OUTPUTS and self.index_ref > 0
        if not (synth_ok or off_ok):
            return                                    # no price source ready yet
        ltq = _f(m.get("last_traded_qty"))
        qty = ltq if 0 < ltq < dv else dv                             # last print, exact price
        missed = dv - qty                                             # traded between snapshots

        # aggressor side from THIS stock's own book at this instant
        bid, ask = self.bid[sym], self.ask[sym]
        if ask > 0 and px >= ask:
            side = 1
        elif bid > 0 and px <= bid:
            side = -1
        elif prev_px and px > prev_px:
            side = 1
        elif prev_px and px < prev_px:
            side = -1
        else:
            side = self.last_side[sym] or 1
        self.last_side[sym] = side

        turnover = qty * px
        row_ask = row_bid = 0.0                                       # this trade's split, in rupees
        if side > 0:
            row_ask += turnover
        else:
            row_bid += turnover
        if missed > 0:                                                # unplaced volume follows the price move
            ms = 1 if px > prev_px else (-1 if px < prev_px else side)
            mt = missed * px
            if ms > 0:
                row_ask += mt
            else:
                row_bid += mt
            turnover += mt
        self.ask_turnover += row_ask
        self.bid_turnover += row_bid
        self._write(sym, px, qty + missed, side, turnover, row_ask, row_bid)

    # ---------- drift check ----------
    def _check_drift(self, synth_val: float, off_val: float):
        """Compare synthetic vs official every DRIFT_CHECK_SECONDS. Warn only after DRIFT_STRIKES
        consecutive bad checks, so one fast-moving second doesn't trigger it."""
        now = time.time()
        if synth_val <= 0 or off_val <= 0 or now - self._last_drift_check < DRIFT_CHECK_SECONDS:
            return
        self._last_drift_check = now
        drift = (synth_val - off_val) / off_val * 100
        if abs(drift) > DRIFT_WARN_PCT:
            self._drift_bad += 1
            if self._drift_bad % DRIFT_STRIKES == 0:
                logger.warning(f"Nifty50 synth: DRIFT {drift:+.3f}% for {self._drift_bad} checks in a row "
                               f"(synthetic {synth_val} vs official {off_val}). Free-float data or divisor is "
                               f"probably stale - save a fresh NSE snapshot.")
        else:
            if self._drift_bad >= DRIFT_STRIKES:
                logger.info(f"Nifty50 synth: drift back to normal ({drift:+.3f}%).")
            self._drift_bad = 0
            if not self._drift_ok_logged:
                self._drift_ok_logged = True
                logger.info(f"Nifty50 synth: synthetic {synth_val} vs official {off_val} ({drift:+.3f}%) - OK")

    # ---------- output ----------
    def _stamp(self):
        now = datetime.now(IST)
        sec, micros = int(now.timestamp()), now.microsecond
        if sec == self.last_ts[0] and micros <= self.last_ts[1]:
            micros = min(self.last_ts[1] + 1, 999_999)
        self.last_ts = (sec, micros)
        return f"{now.strftime('%Y%m%d %H%M%S')} {micros * 10:07d}"

    def _write(self, sym, stock_px, qty, side, turnover, row_ask, row_bid):
        synth_val = round(self.index_price(), 2) if (HAS_FFS and self.divisor and self.ready()) else 0.0
        off_val = self.index_ref

        # (folder label, price) for every enabled output that has a price right now
        targets = []
        if "synthetic" in OUTPUTS and synth_val > 0:
            targets.append((LABEL, synth_val))
        if "official" in OUTPUTS and off_val > 0:
            targets.append((OFFICIAL_LABEL, off_val))
        if not targets:
            return

        # 5-column rows in the same layout as your other instruments (Timestamp;Price;Bid;Ask;Volume):
        # one row for the ASK-side turnover of this trade and/or one for the BID-side turnover. Bid/Ask are
        # set so the chart rule (price >= ask = buy, price <= bid = sell) classifies each row correctly.
        parts = []
        if row_ask > 0:
            parts.append((1, row_ask))
        if row_bid > 0:
            parts.append((-1, row_bid))
        if not parts:
            parts = [(side, turnover)]

        first_ts = None
        with ExitStack() as stack:
            files = []
            for label, price in targets:
                d = os.path.join(BASE_DIR, label)
                os.makedirs(d, exist_ok=True)
                raw = os.path.join(d, "RawData.csv")
                new = not os.path.exists(raw) or os.path.getsize(raw) == 0
                fh = stack.enter_context(open(raw, "a", encoding="utf-8"))
                if new:
                    fh.write(RAW_HEADER + "\n")
                files.append((label, price, fh))
            for pside, amount in parts:
                ts = self._stamp()                      # one timestamp, used for BOTH outputs
                first_ts = first_ts or ts
                vol = _num(round(amount / TURNOVER_UNIT, 2))
                for label, price, fh in files:
                    bid, ask = (price - MIN_SPREAD, price) if pside > 0 else (price, price + MIN_SPREAD)
                    raw_line = f"{ts};{_num(price)};{_num(round(bid, 2))};{_num(round(ask, 2))};{vol}"
                    fh.write(raw_line + "\n")
                    if ghticks is not None and GH_FORMAT != "footprint":
                        ghticks.publish_tick(label, raw_line)
        if ghticks is not None and GH_FORMAT == "footprint":
            # optional 4-column GitHub row: Timestamp;Price;AskTurnover;BidTurnover (this trade only)
            for label, price in targets:
                ghticks.publish_tick(label, f"{first_ts};{_num(price)};{_num(round(row_ask / TURNOVER_UNIT, 2))};"
                                            f"{_num(round(row_bid / TURNOVER_UNIT, 2))}")

        self._check_drift(synth_val, off_val)

        # one Footprint.csv (cumulative totals + both index values for comparison), in the first output's folder
        d = os.path.join(BASE_DIR, FOOTPRINT_LABEL)
        os.makedirs(d, exist_ok=True)
        fp = os.path.join(d, "Footprint.csv")
        new = not os.path.exists(fp) or os.path.getsize(fp) == 0
        with open(fp, "a", encoding="utf-8") as fh:
            if new:
                fh.write(FP_HEADER + "\n")
            fh.write(";".join([
                first_ts, _num(targets[0][1]), self.c[sym]["name"], _num(stock_px), _num(qty),
                "ASK" if side > 0 else "BID", _num(round(turnover, 2)),
                _num(round(self.ask_turnover, 2)), _num(round(self.bid_turnover, 2)),
                _num(round(self.ask_turnover - self.bid_turnover, 2)),
                _num(synth_val), _num(off_val),
            ]) + "\n")
        self.rows += 1


# ---------- module-level wiring used by the collector ----------
_constituents = _load_constituents()
if not _constituents:
    SYN_OFF_REASON = "no constituents file and the NSE download failed: " + (FAIL_REASON or "see warnings above")
if _constituents and not HAS_FFS and "synthetic" in OUTPUTS and LEARN and np is not None:
    LEARN_MODE = True
    HAS_FFS = True
    SHARES_SOURCE = "weights LEARNED from the official index (approximate, no NSE data available)"
    logger.warning("Nifty50 synth: no free-float data from NSE -> LEARN mode: weights are estimated from the official "
                   "index feed. Synthetic starts after about 10-15 minutes of live data (or at once next day).")
if _constituents and not HAS_FFS and "synthetic" in OUTPUTS:
    logger.warning("Nifty50 synth: no free_float_shares available (NSE data could not be read and the constituents "
                   "file has none) -> the SYNTHETIC output is switched off, OFFICIAL continues. Commit "
                   "nifty50_constituents.csv with symbol,free_float_shares to get the synthetic output.")
    SYN_OFF_REASON = ("no free_float_shares in nifty50_constituents.csv and NSE data unreadable: "
                      + (FAIL_REASON or "no error recorded"))
    OUTPUTS.discard("synthetic")
    OUTPUTS.add("official")
_engine = SyntheticNifty(_constituents) if _constituents else None
ENABLED = _engine is not None

# folders (GitHub labels) that receive RawData.csv rows, and the folder that holds Footprint.csv
LABELS = ([LABEL] if "synthetic" in OUTPUTS else []) + ([OFFICIAL_LABEL] if "official" in OUTPUTS else [])
FOOTPRINT_LABEL = LABELS[0] if LABELS else LABEL

# symbols to ADD to your existing SymbolUpdate subscription
SYMBOLS = list(_constituents.keys())
if ENABLED:
    SYMBOLS.append(INDEX_SYMBOL)     # official price output + comparison column + previous close / calibration fallback


def on_tick(message: dict):
    """Call from on_message for every SymbolUpdate. Never raises."""
    if _engine is None:
        return
    try:
        _engine.on_tick(message)
    except Exception as e:
        logger.error(f"Nifty50 synth error: {e}")


def status() -> str:
    """One line for the log: is synthetic ON, and if not, exactly why."""
    if _engine is None:
        return f"Nifty50: DISABLED - {SYN_OFF_REASON}"
    if LEARN_MODE and "synthetic" in OUTPUTS:
        L = _engine.learner
        return (f"Nifty50: synthetic in LEARN mode (weights estimated from the official index; {L.n} samples so far"
                f"{', ready' if _engine.divisor else ', collecting - synthetic starts after about ' + str(LEARN_MIN_SAMPLES) + ' samples (~10-15 min of live data)'})"
                f" + official {'ON' if 'official' in OUTPUTS else 'off'}")
    if "synthetic" in OUTPUTS:
        return (f"Nifty50: synthetic ON ({len(_constituents)} stocks, shares from {SHARES_SOURCE}, "
                f"divisor={'known ' + format(_engine.divisor, ',.4f') if _engine.divisor else 'calibrates from previous closes once all stocks have ticked'})"
                f" + official {'ON' if 'official' in OUTPUTS else 'off'}")
    return f"Nifty50: synthetic OFF - {SYN_OFF_REASON or 'not requested'}; official {'ON' if 'official' in OUTPUTS else 'off'}"


def reload_learned():
    """Call after the saved weights were restored from Drive/GitHub (they are restored after import)."""
    if _engine is not None and _engine.learner is not None:
        _engine.learner.load()
        _engine.learner.last_solve = 0.0


def stats() -> str:
    if _engine is None:
        return "nifty50 synth disabled"
    syn, off = _engine.index_price(), _engine.index_ref
    learn_txt = ""
    if _engine.learner is not None:
        L = _engine.learner
        learn_txt = f" learn(samples={L.n}, fit_rms={'%.2f' % L.rms if L.rms is not None else 'n/a'}pts, active={'yes' if _engine.divisor else 'no'})"
    drift_txt = f" drift={(syn - off) / off * 100:+.3f}%" if syn > 0 and off > 0 else ""
    waiting = [_constituents[x]["name"] for x in _constituents if x not in _engine.ticked]
    wait_txt = f" NO FEED YET for {len(waiting)}: {','.join(waiting[:12])}" if waiting else ""
    return (f"nifty50 synth: ticked={len(_engine.ticked)}/{len(_constituents)} divisor={_engine.divisor:.4f} "
            f"synthetic={_engine.index_price():.2f} official={_engine.index_ref:.2f} outputs={'+'.join(sorted(OUTPUTS))}{drift_txt}{learn_txt} rows={_engine.rows} "
            f"askT={_engine.ask_turnover:,.0f} bidT={_engine.bid_turnover:,.0f}{wait_txt}")


if __name__ == "__main__":
    # Quick check you can run before the collector:  python fyers_nifty_synth.py
    import sys
    print(status())
    if _engine is not None:
        print(f"stocks loaded: {len(_constituents)}  free-float shares known: {HAS_FFS}  divisor: {_engine.divisor}")
        for k, v in list(_constituents.items())[:3]:
            print("  ", k, v)
    if FAIL_REASON:
        print("NSE read failed:", FAIL_REASON)
    sys.exit(0 if (_engine is not None and "synthetic" in OUTPUTS) else 1)
