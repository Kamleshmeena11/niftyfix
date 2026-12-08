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

Environment (all optional except the constituents file):
    NIFTY50_CONSTITUENTS_CSV  default "nifty50_constituents.csv", columns: symbol[,free_float_shares][,fyers_symbol]
                              If the file is missing it is downloaded from NSE (ind_nifty50list.csv) and refreshed daily.
                              free_float_shares is only needed for NIFTY50_PRICE_MODE=synthetic.
                              symbol "RELIANCE" -> NSE:RELIANCE-EQ. Give fyers_symbol for odd names if needed.
    NIFTY50_DIVISOR           fixed NSE divisor. If unset it is calibrated automatically:
    NIFTY50_PREV_CLOSE          previous close of Nifty 50 -> divisor from the stocks' prev_close_price (best), else
                              the first live tick of NSE:NIFTY50-INDEX (subscribed for calibration only)
    NIFTY50_TURNOVER_UNIT     divide rupee turnover by this in RawData.csv (default 1)
    NIFTY50_PRICE_MODE        "official" (default, exact NSE price) or "synthetic"
    NIFTY50_LABEL             default "nifty50"
"""
import csv
import json
import logging
import os
import time
from datetime import datetime
from zoneinfo import ZoneInfo

import requests

try:
    import github_tick_publisher as ghticks
except ImportError:
    ghticks = None

logger = logging.getLogger("nifty50_synth")
IST = ZoneInfo("Asia/Kolkata")

CONSTITUENTS_CSV = os.environ.get("NIFTY50_CONSTITUENTS_CSV", "nifty50_constituents.csv")
LABEL = os.environ.get("NIFTY50_LABEL", "nifty50")
FIXED_DIVISOR = float(os.environ.get("NIFTY50_DIVISOR", "0") or 0)
PREV_CLOSE = float(os.environ.get("NIFTY50_PREV_CLOSE", "0") or 0)
TURNOVER_UNIT = float(os.environ.get("NIFTY50_TURNOVER_UNIT", "1") or 1)
# "official"  (default): Price column = the live official Nifty 50 value from Fyers (NSE:NIFTY50-INDEX), so it
#                         matches NSE exactly. Turnover + buy/sell still come from the 50 stocks' trades.
# "synthetic": Price column = computed from the 50 stocks (may differ slightly from NSE).
# GitHub row format for the HTML chart: "raw" (default) = 5-column rows Timestamp;Price;Bid;Ask;Volume (works with
# the existing HTML; Volume = rupee turnover, ask-side and bid-side turnover as separate rows),
# "footprint" = 4-column Timestamp;Price;AskTurnover;BidTurnover. Local RawData.csv / Footprint.csv are not affected.
GH_FORMAT = os.environ.get("NIFTY50_GH_FORMAT", "raw").strip().lower()
PRICE_MODE = os.environ.get("NIFTY50_PRICE_MODE", "official").strip().lower()
INDEX_SYMBOL = "NSE:NIFTY50-INDEX"     # used only for divisor calibration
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
HAS_FFS = True        # False when the constituents file has no free_float_shares -> synthetic price unavailable


def _download_constituents() -> bool:
    """Fetch NSE's official Nifty 50 list (Symbol column) and save it as the constituents file.
    NSE blocks requests without a browser-like header; cloud IPs are sometimes blocked anyway."""
    try:
        r = requests.get(NSE_LIST_URL, timeout=30, headers={
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) "
                          "Chrome/124.0 Safari/537.36",
            "Accept": "text/csv,*/*", "Accept-Language": "en-US,en;q=0.9",
            "Referer": "https://www.nseindia.com/"})
        r.raise_for_status()
        rows = list(csv.DictReader(r.text.splitlines()))
        syms = [(x.get("Symbol") or x.get("symbol") or "").strip().upper() for x in rows]
        syms = [x for x in syms if x]
        if len(syms) < 45:
            raise RuntimeError(f"only {len(syms)} symbols in downloaded list")
        with open(CONSTITUENTS_CSV, "w", newline="", encoding="utf-8") as fh:
            w = csv.writer(fh)
            w.writerow(["symbol", "free_float_shares"])
            for x in syms:
                w.writerow([x, ""])
        logger.info(f"Nifty50 synth: downloaded {len(syms)} constituents from NSE -> {CONSTITUENTS_CSV}")
        return True
    except Exception as e:
        logger.warning(f"Nifty50 synth: could not download NSE constituents ({e}).")
        return False


def _load_constituents() -> dict:
    """{fyers_symbol: {"name", "ffs"}}. Missing file -> auto-download from NSE. free_float_shares is optional."""
    global HAS_FFS
    out = {}
    stale = (os.path.isfile(CONSTITUENTS_CSV)
             and os.path.getsize(CONSTITUENTS_CSV) > 0
             and _no_ffs_file_is_old())
    if not os.path.isfile(CONSTITUENTS_CSV) or stale:
        if not _download_constituents() and not os.path.isfile(CONSTITUENTS_CSV):
            logger.warning(f"Synthetic Nifty 50 disabled: {CONSTITUENTS_CSV} not found and the NSE download failed. "
                           f"Commit that file (columns: symbol[,free_float_shares]).")
            return out
    missing_ffs = False
    with open(CONSTITUENTS_CSV, newline="", encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            r = {k.strip().lower(): (v or "").strip() for k, v in r.items() if k}
            name = (r.get("symbol") or "").upper()
            if not name:
                continue
            fsym = r.get("fyers_symbol") or f"NSE:{name}-EQ"
            ffs = _f(r.get("free_float_shares"))
            if ffs <= 0:
                missing_ffs = True
                ffs = 1.0
            out[fsym] = {"name": name, "ffs": ffs}
    HAS_FFS = not missing_ffs
    if len(out) != 50:
        logger.warning(f"Constituents file has {len(out)} stocks, expected 50.")
    return out


def _no_ffs_file_is_old() -> bool:
    """A downloaded list (no free-float column filled) is refreshed after 1 day; a hand-made file never is."""
    try:
        with open(CONSTITUENTS_CSV, newline="", encoding="utf-8") as fh:
            first = next(csv.DictReader(fh), None)
        if first and _f(first.get("free_float_shares")) > 0:
            return False
        return time.time() - os.path.getmtime(CONSTITUENTS_CSV) > 86400
    except Exception:
        return False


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
        self.weighted_sum = 0.0
        self.updates = 0
        self.index_ref = 0.0
        self.divisor = FIXED_DIVISOR or self._load_cached_divisor()
        self.ask_turnover = 0.0
        self.bid_turnover = 0.0
        self.last_ts = (0, 0)
        self.rows = 0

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

    def _try_calibrate(self):
        if self.divisor or not self.ready() or not HAS_FFS:
            return
        if PREV_CLOSE and all(v > 0 for v in self.prev_close.values()):
            self.divisor = sum(self.c[s]["ffs"] * self.prev_close[s] for s in self.c) / PREV_CLOSE
            logger.info(f"Nifty50 synth: divisor from previous closes = {self.divisor:.6f}")
        elif self.index_ref > 0:
            self.divisor = self.weighted_sum / self.index_ref
            logger.info(f"Nifty50 synth: divisor against live Nifty {self.index_ref} = {self.divisor:.6f}")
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
        if PRICE_MODE == "official":
            if self.index_ref <= 0:
                return                                # wait for the first official index tick
        elif not (self.ready() and self.divisor):
            return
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

    # ---------- output ----------
    def _stamp(self):
        now = datetime.now(IST)
        sec, micros = int(now.timestamp()), now.microsecond
        if sec == self.last_ts[0] and micros <= self.last_ts[1]:
            micros = min(self.last_ts[1] + 1, 999_999)
        self.last_ts = (sec, micros)
        return f"{now.strftime('%Y%m%d %H%M%S')} {micros * 10:07d}"

    def _write(self, sym, stock_px, qty, side, turnover, row_ask, row_bid):
        synth = round(self.index_price(), 2)
        official = self.index_ref
        idx = official if (PRICE_MODE == "official" and official > 0) else synth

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

        d = os.path.join(BASE_DIR, LABEL)
        os.makedirs(d, exist_ok=True)
        raw = os.path.join(d, "RawData.csv")
        new = not os.path.exists(raw) or os.path.getsize(raw) == 0
        first_ts = None
        with open(raw, "a", encoding="utf-8") as fh:
            if new:
                fh.write(RAW_HEADER + "\n")
            for pside, amount in parts:
                ts = self._stamp()
                first_ts = first_ts or ts
                bid, ask = (idx - MIN_SPREAD, idx) if pside > 0 else (idx, idx + MIN_SPREAD)
                raw_line = (f"{ts};{_num(idx)};{_num(round(bid, 2))};{_num(round(ask, 2))};"
                            f"{_num(round(amount / TURNOVER_UNIT, 2))}")
                fh.write(raw_line + "\n")
                if ghticks is not None and GH_FORMAT != "footprint":
                    ghticks.publish_tick(LABEL, raw_line)
        if ghticks is not None and GH_FORMAT == "footprint":
            # optional 4-column GitHub row: Timestamp;Price;AskTurnover;BidTurnover (this trade only)
            ghticks.publish_tick(LABEL, f"{first_ts};{_num(idx)};{_num(round(row_ask / TURNOVER_UNIT, 2))};"
                                        f"{_num(round(row_bid / TURNOVER_UNIT, 2))}")

        fp = os.path.join(d, "Footprint.csv")
        new = not os.path.exists(fp) or os.path.getsize(fp) == 0
        with open(fp, "a", encoding="utf-8") as fh:
            if new:
                fh.write(FP_HEADER + "\n")
            fh.write(";".join([
                first_ts, _num(idx), self.c[sym]["name"], _num(stock_px), _num(qty),
                "ASK" if side > 0 else "BID", _num(round(turnover, 2)),
                _num(round(self.ask_turnover, 2)), _num(round(self.bid_turnover, 2)),
                _num(round(self.ask_turnover - self.bid_turnover, 2)),
                _num(synth), _num(official),
            ]) + "\n")
        self.rows += 1


# ---------- module-level wiring used by the collector ----------
_constituents = _load_constituents()
if _constituents and not HAS_FFS and PRICE_MODE != "official":
    logger.warning("Nifty50 synth: no free_float_shares in the constituents file -> using the official index price.")
    PRICE_MODE = "official"
_engine = SyntheticNifty(_constituents) if _constituents else None
ENABLED = _engine is not None

# symbols to ADD to your existing SymbolUpdate subscription
SYMBOLS = list(_constituents.keys())
if ENABLED and (PRICE_MODE == "official" or not (FIXED_DIVISOR or _engine.divisor or PREV_CLOSE)):
    SYMBOLS.append(INDEX_SYMBOL)


def on_tick(message: dict):
    """Call from on_message for every SymbolUpdate. Never raises."""
    if _engine is None:
        return
    try:
        _engine.on_tick(message)
    except Exception as e:
        logger.error(f"Nifty50 synth error: {e}")


def stats() -> str:
    if _engine is None:
        return "nifty50 synth disabled"
    return (f"nifty50 synth: stocks={len(_engine.seen)}/50 divisor={_engine.divisor:.4f} "
            f"synthetic={_engine.index_price():.2f} official={_engine.index_ref:.2f} mode={PRICE_MODE} rows={_engine.rows} "
            f"askT={_engine.ask_turnover:,.0f} bidT={_engine.bid_turnover:,.0f}")
