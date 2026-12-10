#!/usr/bin/env python3
"""NQ Flow CME relay: Databento live CME Globex NQ futures -> NQ Flow app, on this PC only.

What it does
- Reads your Databento API key from key.txt next to this file (or the DATABENTO_API_KEY environment variable).
  The key is only sent to Databento. It is never printed, logged or sent to the app.
- Subscribes to the NQ front-month contract on GLBX.MDP3: every trade (with aggressor side) and the order book
  (10 levels, or top of book, or none, depending on what the Databento plan includes).
- Builds 1-minute bars with footprint rows at 0.25 (buy volume, sell volume, trade counts, aggressive order counts)
  and big prints (all fills of one aggressor event joined into one trade). Stores them in the data folder,
  one file per UTC day, and keeps the last 30 days.
- Fills older days from Databento historical trades the first time the app asks for them.
- Serves the app over ws://127.0.0.1:8765. Only this PC can connect, and only from the NQ Flow web page.
  Protocol: server/cme-relay.md in the app repository.

Start:  start_relay.bat   (or: python nq_relay.py)
Test without Databento:  python nq_relay.py --mock   (random NQ-like data, to check the app connection)
"""
import argparse
import asyncio
import re
import datetime as dt
import gzip
import hmac
import json
import logging
import os
import random
import threading
import time
from array import array

HERE = os.path.dirname(os.path.abspath(__file__))
TICK = 0.25
DATASET = "GLBX.MDP3"
ALLOWED_ORIGINS = {"https://kaskary81.github.io"}
CLOUD_DAYS = 2  # days copied to the cloud for the phone (server keeps 3)
CLOUD_MINQ = 5  # prints copied to the cloud from this size up
SUPA = os.environ.get("NQ_RELAY_SUPA_TEST") or "https://ivmmnsjiekhjxkhllncb.supabase.co/rest/v1/rpc/"
SUPA_KEY = "sb_publishable_RTHsaxZXVmRBQziLbFJX8g_PAaZzIbF"
PRINT_MIN = 5  # prints older than 30 h are kept from this size up (all sizes for the last 30 h)
FILL_MIN = 5  # single fills kept for Big Trades input "Volume" (fill mode)
RECENT = 30 * 3600
log = logging.getLogger("nq-relay")
SHIFT = 0.0  # tests only (--test-shift): clock offset in seconds


def clock():
    return time.time() + SHIFT


# ---------------------------------------------------------------- contract calendar
MONTHS = [(3, "H"), (6, "M"), (9, "U"), (12, "Z")]


def third_friday(y, m):
    d = dt.date(y, m, 15)
    return d + dt.timedelta(days=(4 - d.weekday()) % 7)


NY = None


def session_day(t_s):
    """Globex session date of a time: the session starts 18:00 New York the evening before."""
    global NY
    if NY is None:
        from zoneinfo import ZoneInfo
        NY = ZoneInfo("America/New_York")
    return (dt.datetime.fromtimestamp(t_s, NY) + dt.timedelta(hours=6)).date()


def next_session_start(t_s):
    """next 18:00 New York after t_s (s)."""
    session_day(t_s)
    d = dt.datetime.fromtimestamp(t_s, NY)
    day = d.date() if d.hour < 18 else d.date() + dt.timedelta(days=1)
    return int(dt.datetime(day.year, day.month, day.day, 18, 0, tzinfo=NY).timestamp())


ROLL_DAYS = 4  # CME equity index roll date: the Monday before the third Friday of the expiry month


def front_month(day=None):
    """NQ front month, CME rule (cmegroup.com equity index roll dates): the roll date is the Monday before the third
    Friday of Mar/Jun/Sep/Dec, so the next contract leads from the session that opens Sunday 18:00 New York.
    (Until Dec 2026 this used the older 'Thursday 8 days before expiry' rule: it moved to the thin next contract
    4 days early.) day = session date."""
    day = day or session_day(clock())
    for y in (day.year, day.year + 1):
        for m, code in MONTHS:
            if day < third_friday(y, m) - dt.timedelta(days=ROLL_DAYS):
                return "NQ%s%d" % (code, y % 10)
    return "NQH%d" % ((day.year + 2) % 10)


def utc_day(t_s):
    return dt.datetime.fromtimestamp(t_s, dt.timezone.utc).strftime("%Y-%m-%d")


def day_start(day):
    return int(dt.datetime.strptime(day, "%Y-%m-%d").replace(tzinfo=dt.timezone.utc).timestamp())


def side_of(s):
    """Databento trade side: 'B' = buy aggressor, 'A' = sell aggressor, 'N' = not given."""
    s = str(getattr(s, "value", s))
    return 1 if s == "B" else -1 if s == "A" else 0


def add_span(spans, a, b):
    if b <= a:
        return
    spans.append([a, b])
    spans.sort()
    out = []
    for s in spans:
        if out and s[0] <= out[-1][1]:
            out[-1][1] = max(out[-1][1], s[1])
        else:
            out.append(list(s))
    spans[:] = out


def cut_span(spans, a, b):
    out = []
    for x, y in spans:
        if y <= a or x >= b:
            out.append([x, y])
        else:
            if x < a:
                out.append([x, a])
            if y > b:
                out.append([b, y])
    spans[:] = out


def gaps(spans, a, b):
    out, t = [], a
    for x, y in spans:
        if y <= t:
            continue
        if x >= b:
            break
        if x > t:
            out.append([t, x])
        t = max(t, y)
    if t < b:
        out.append([t, b])
    return out


# ---------------------------------------------------------------- store
class Store:
    """Minute bars with footprint rows, prints and fills, plus the time spans they fully cover."""

    def __init__(self, keep_days):
        self.keep_days = keep_days
        self.bars = {}  # minute (s) -> [o, h, l, c, v, fp]; fp = {tick: [ask, bid, buyN, sellN, buyO, sellO, noSide]} or packed array
        self.prints = []  # [t_ms, vwap, size, side, first, last, lo, hi, fills]
        self.fills = []  # [t_ms, price, size, side]
        self.cov = []  # covered spans [a, b) in seconds
        self.last_px = None
        self.last_side = 1
        self.grp = None
        self.lock = threading.RLock()
        self.dirty = set()  # minutes changed since the last cloud push
        self.new_prints = []  # prints not yet pushed to the cloud

    def add(self, t_ns, price, size, side, key):
        """one fill; returns the side used (1 buy aggressor, -1 sell aggressor, 0 no aggressor).
        CME gives no aggressor for some trades (the match at the reopen after a pause, opening auction): they count in
        the candle, volume and a 7th row field (no-aggressor volume; NQ Flow shows it half bid / half ask, delta 0),
        and are never a trade count, an aggressive order or a big print."""
        with self.lock:
            t_ms = t_ns // 1_000_000
            m = t_ns // 1_000_000_000 // 60 * 60
            b = self.bars.get(m)
            self.dirty.add(m)
            if b is None:
                b = self.bars[m] = [price, price, price, price, 0, {}]
            elif not isinstance(b[5], dict):
                b[5] = unpack(b[5])
            if price > b[1]:
                b[1] = price
            if price < b[2]:
                b[2] = price
            b[3] = price
            b[4] += size
            k = int(round(price / TICK))
            r = b[5].get(k)
            if r is None:
                r = b[5][k] = [0, 0, 0, 0, 0, 0, 0]
            if side == 0:
                r[6] += size
                return 0
            if side > 0:
                r[0] += size
                r[2] += 1
            else:
                r[1] += size
                r[3] += 1
            if size >= FILL_MIN:
                self.fills.append([t_ms, price, size, side])
            g = self.grp
            if g and (g["key"] != key or g["side"] != side):
                self._close()
                g = None
            if g is None:
                g = self.grp = {"key": key, "t": t_ms, "side": side, "q": 0, "pq": 0.0, "first": price, "last": price,
                                "lo": price, "hi": price, "n": 0, "m": m, "k0": k}
            g["q"] += size
            g["pq"] += price * size
            g["last"] = price
            g["lo"] = min(g["lo"], price)
            g["hi"] = max(g["hi"], price)
            g["n"] += 1
            g["w"] = clock()
            return side

    def _close(self):
        g, self.grp = self.grp, None
        if not g or g["q"] <= 0:
            return
        b = self.bars.get(g["m"])  # one aggressive order, counted once, at its first fill's price (as NQ Flow counts live)
        if b:
            if not isinstance(b[5], dict):
                b[5] = unpack(b[5])
            r = b[5].get(g["k0"])
            if r:
                r[4 if g["side"] > 0 else 5] += 1
        pr = [g["t"], round(g["pq"] / g["q"], 4), g["q"], g["side"], g["first"], g["last"], g["lo"], g["hi"], g["n"]]
        self.prints.append(pr)
        if g["q"] >= CLOUD_MINQ:
            self.new_prints.append(pr)
            len(self.new_prints) > 20000 and self.new_prints.pop(0)

    def flush(self, idle=0.0):
        """close the open aggressor event (if no fill arrived for idle seconds)."""
        with self.lock:
            if self.grp and clock() - self.grp["w"] >= idle:
                self._close()

    def compact(self, before_s):
        """pack footprint rows of finished minutes (less memory)."""
        with self.lock:
            for t, b in self.bars.items():
                if t < before_s and isinstance(b[5], dict) and not (self.grp and self.grp["m"] == t):
                    b[5] = pack(b[5])

    def clear(self, a, b):
        """drop everything in [a, b) seconds (before it is downloaded again)."""
        with self.lock:
            for t in [t for t in self.bars if a <= t < b]:
                del self.bars[t]
            self.prints = [p for p in self.prints if not (a * 1000 <= p[0] < b * 1000)]
            self.fills = [f for f in self.fills if not (a * 1000 <= f[0] < b * 1000)]
            cut_span(self.cov, a, b)

    def rows(self, since, upto):
        with self.lock:
            out = []
            for t in sorted(x for x in self.bars if since <= x < upto):
                o, h, l, c, v, fp = self.bars[t]
                fp = fp if isinstance(fp, dict) else unpack(fp)
                rows = [[k * TICK] + r for k, r in sorted(fp.items())] or None
                out.append([t, o, h, l, c, v, rows])
            return out

    def rows_for(self, minutes):
        """bars rows for the given minutes (those that exist)."""
        with self.lock:
            out = []
            for t in sorted(minutes):
                b = self.bars.get(t)
                if not b:
                    continue
                fp = b[5] if isinstance(b[5], dict) else unpack(b[5])
                out.append([t, b[0], b[1], b[2], b[3], b[4], [[k * TICK] + r for k, r in sorted(fp.items())] or None])
            return out

    def big(self, s_ms, u_ms, minq, mode):
        with self.lock:
            if mode == "fill":
                return [[t, p, q, sd, p, p, p, p, 1] for t, p, q, sd in self.fills if s_ms <= t < u_ms and q >= minq]
            return [r for r in self.prints if s_ms <= r[0] < u_ms and r[2] >= minq]

    def sort(self):
        with self.lock:
            self.prints.sort(key=lambda r: r[0])
            self.fills.sort(key=lambda r: r[0])

    # ---- disk: one gzip JSON file per UTC day, written to a temp file then renamed
    def save_day(self, folder, day):
        d0 = day_start(day)
        d1 = d0 + 86400
        with self.lock:
            bars = {str(t): b[:5] + [{str(k): r for k, r in (b[5] if isinstance(b[5], dict) else unpack(b[5])).items()}]
                    for t, b in self.bars.items() if d0 <= t < d1}
            prints = [p for p in self.prints if d0 * 1000 <= p[0] < d1 * 1000 and p[2] >= PRINT_MIN]
            fills = [f for f in self.fills if d0 * 1000 <= f[0] < d1 * 1000]
            cov = [[max(a, d0), min(b, d1)] for a, b in self.cov if b > d0 and a < d1]
        if not bars and not cov:
            return
        os.makedirs(folder, exist_ok=True)
        tmp = os.path.join(folder, day + ".json.gz.tmp")
        with gzip.open(tmp, "wt", encoding="utf-8", compresslevel=5) as f:
            json.dump({"v": 1, "day": day, "cov": cov, "bars": bars, "prints": prints, "fills": fills}, f, separators=(",", ":"))
        os.replace(tmp, os.path.join(folder, day + ".json.gz"))

    def load_day(self, folder, day):
        p = os.path.join(folder, day + ".json.gz")
        if not os.path.exists(p):
            return
        try:
            with gzip.open(p, "rt", encoding="utf-8") as f:
                d = json.load(f)
        except Exception as e:
            log.warning("could not read %s (%s); that day will be downloaded again", os.path.basename(p), e)
            return
        with self.lock:  # only what is not in memory already (a day built live is never counted twice)
            have = [list(x) for x in self.cov]
            inside = lambda t_s: any(a <= t_s < b for a, b in have)  # noqa: E731
            for t, b in d.get("bars", {}).items():
                t = int(t)
                if t not in self.bars and not inside(t):
                    self.bars[t] = b[:5] + [pack({int(k): (list(r) + [0] * 7)[:7] for k, r in b[5].items()})]  # older files: 6 fields
            self.prints.extend(p for p in d.get("prints", []) if not inside(p[0] // 1000))
            self.fills.extend(f for f in d.get("fills", []) if not inside(f[0] // 1000))
            for a, b in d.get("cov", []):
                add_span(self.cov, a, b)
        self.sort()

    def trim(self, folder):
        now = clock()
        cut = now - self.keep_days * 86400
        with self.lock:
            for t in [t for t in self.bars if t < cut]:
                del self.bars[t]
            old = (now - RECENT) * 1000
            self.prints = [p for p in self.prints if p[0] >= cut * 1000 and (p[2] >= PRINT_MIN or p[0] >= old)]
            self.fills = [f for f in self.fills if f[0] >= cut * 1000]
            cut_span(self.cov, 0, int(cut))
        if os.path.isdir(folder):
            for n in os.listdir(folder):
                if n.endswith(".json.gz"):
                    try:
                        if day_start(n[:10]) + 86400 < cut:
                            os.remove(os.path.join(folder, n))
                    except (ValueError, OSError):
                        pass


def pack(fp):
    a = array("i")
    for k, r in fp.items():
        a.append(k)
        a.extend(int(x) for x in r)
    return a


def unpack(a):
    return {a[i]: list(a[i + 1:i + 8]) for i in range(0, len(a), 8)}


# ---------------------------------------------------------------- relay
class Relay:
    def __init__(self, args):
        self.args = args
        self.folder = args.data
        self.st = Store(args.keep_days)
        self.symbol = front_month()
        self.clients = set()
        self.loop = None
        self.depth = None
        self.depth_sent = 0.0
        self.key = None
        self.live_from = None  # start (s) of the live span currently being built
        self.hist_lock = None
        self.hist_end = None  # newest time Databento historical can serve (s)
        self.hist_checked = 0
        self.loaded = set()  # UTC days read from the data folder
        self.caught_up = threading.Event()  # trades replay has reached real time
        # order book schemas, best first (plan may not include them). Top of book comes as tbbo (best bid / ask with
        # each trade): every quote change (mbp-1) is 10x more data than a home connection keeps up with at the open
        # (Databento "slow client ... skipped records", then the session drops); mbp-1 only if tbbo is not in the plan
        self.books = ["mbp-10", "tbbo", "mbp-1"]
        self.book_i = 0
        self.last_ts = 0  # newest trade received (ns)
        self.last_rec = 0.0
        self.app_wait = 0  # requests from NQ Flow waiting for a download (they go before the background download)
        self.cloud = None  # push key for the cloud copy (phone), from cloud.txt
        self.token = None  # server: private token every connection must carry (?t=...)
        tp = args.token_file or os.path.join(HERE, "token.txt")
        try:
            with open(tp, encoding="utf-8") as f:
                tk = f.read().strip()
            if len(tk) < 16 or not re.fullmatch(r"[A-Za-z0-9_-]+", tk):
                raise SystemExit("token.txt is not valid (16 or more letters / digits)")
            self.token = tk
        except FileNotFoundError:
            if args.token_file:
                raise SystemExit("token file not found: %s" % args.token_file)
        self.cloud_days = set()  # UTC days fully copied to the cloud
        self.cloud_err = 0.0
        self.cloud_ok = False
        self.db_ok = False  # Databento live session connected
        self.rolls = {}  # contract roll: session start (s) -> [offset (points, new - old), old symbol, new symbol]
        self.rolls_try = 0.0
        self.replay_min = 0  # Databento live replay cannot start before this (s); earlier part comes from historical

    def load_key(self):
        k = os.environ.get("DATABENTO_API_KEY", "").strip()
        p = os.path.join(HERE, "key.txt")
        if not k and os.path.exists(p):
            with open(p, encoding="utf-8-sig") as f:
                k = f.read().strip()
        if not (k.startswith("db-") and len(k) >= 20 and " " not in k):
            raise SystemExit("No valid Databento API key (it starts with db-). Delete key.txt and run start_relay.bat again to paste it.")
        self.key = k

    # ---- to the app
    def broadcast(self, obj):
        if self.clients and self.loop:
            msg = json.dumps(obj, separators=(",", ":"))
            self.loop.call_soon_threadsafe(self._fan, msg)

    def _fan(self, msg):
        for ws in list(self.clients):
            asyncio.ensure_future(self._send(ws, msg))

    async def _send(self, ws, msg):
        try:
            await ws.send(msg)
        except Exception:
            self.clients.discard(ws)

    def hello(self):
        caps = ["bars", "trades"] + (["depth"] if self.args.mock or self.book_i < len(self.books) else [])
        return {"op": "hello", "v": 1, "symbol": self.symbol, "tick": TICK, "caps": caps,
                "db": bool(self.args.mock or self.db_ok), "adj": self.adj(), "roll": self.roll_pending()}

    # ---- contract roll: NQ Flow shifts the older contract's prices by the difference at the roll (back-adjusted),
    # so prior-day levels and the chart join the current contract without a jump. The relay keeps raw prices and
    # works out the difference from Databento historical: last trades of both contracts before the 17:00 close.
    def roll_starts(self):
        """session starts (s) of the rolls inside the kept days, oldest first."""
        out = []
        day = session_day(clock())
        for k in range(self.args.keep_days + 2):
            d = day - dt.timedelta(days=k)
            if front_month(d) != front_month(d - dt.timedelta(days=1)):
                p = d - dt.timedelta(days=1)
                out.append(int(dt.datetime(p.year, p.month, p.day, 18, 0, tzinfo=NY).timestamp()))
        return sorted(out)

    def adj(self):
        """[[session start (s), offset (points)], ...] of the rolls with a known offset."""
        return [[t, self.rolls[t][0]] for t in self.roll_starts() if t in self.rolls]

    def roll_pending(self):
        """a roll inside the kept days whose offset is not known yet (NQ Flow says the old contract is not adjusted)."""
        return not self.args.mock and any(t not in self.rolls for t in self.roll_starts())

    def load_rolls(self):
        try:
            with open(os.path.join(self.folder, "rolls.json"), encoding="utf-8") as f:
                d = json.load(f)
            self.rolls = {int(k): [float(v[0]), str(v[1]), str(v[2])] for k, v in d.items()
                          if isinstance(v, list) and len(v) == 3 and abs(float(v[0])) < 3000}
        except (OSError, ValueError, TypeError, KeyError, IndexError):
            self.rolls = {}

    def roll_offset(self, rs):
        """new - old price at the roll: last trade of each contract in the 30 minutes before the last 17:00 New York
        close before the roll (4 h if one of them did not trade then). The roll session opens Sunday 18:00, so that
        close is Friday's: up to 3 days back. None while historical has not reached it."""
        import databento as db
        old = front_month(session_day(rs - 60))
        new = front_month(session_day(rs))
        # 17:00 New York of the weekdays before the roll session (local time: right across a daylight-saving change)
        d0 = dt.datetime.fromtimestamp(rs, NY).date()
        closes = []
        for k in range(0, 6):
            d = d0 - dt.timedelta(days=k)
            if d.weekday() < 5:
                c = int(dt.datetime(d.year, d.month, d.day, 17, 0, tzinfo=NY).timestamp())
                if c < rs:
                    closes.append(c)
        closes = closes[:2]  # the last close before the roll, and the one before it (holiday)
        if not closes or self.hist_available() < closes[0]:
            return None
        client = db.Historical(key=self.key)

        def last(sym, a, b):
            px = None
            for r in client.timeseries.get_range(dataset=DATASET, schema="trades", symbols=[sym], stype_in="raw_symbol",
                                                 start=a * 1_000_000_000, end=b * 1_000_000_000):
                if isinstance(r, db.TradeMsg) and r.size > 0 and r.price != db.UNDEF_PRICE:
                    px = r.price / 1e9
            return px

        for c in closes:
            for back in (1800, 4 * 3600):
                a, b = c - back, c
                po, pn = last(old, a, b), last(new, a, b)
                if po and pn:
                    return [round((pn - po) / TICK) * TICK, old, new]
        return None

    def drop_wrong_rolls(self):
        """a roll stored by the older rule ('Thursday 8 days before expiry': session from Wednesday 18:00 New York)
        on a day that is no roll now (Dec 2026: Wed 9 Dec instead of Sun 13 Dec). The minutes, prints and fills stored
        from then up to the real roll are from the thin next contract: they are dropped (memory and day files) and
        downloaded again for the right contract. Any other unexpected entry is only removed from rolls.json."""
        now = int(clock())
        good = set(self.roll_starts())
        bad = [rs for rs in self.rolls if rs not in good and not (front_month(session_day(rs)) == self.rolls[rs][2]
                                                                    and front_month(session_day(rs - 60)) == self.rolls[rs][1])]
        if not bad:
            return
        clear = []
        for rs in sorted(bad):
            old, new = self.rolls[rs][1], self.rolls[rs][2]
            m = re.fullmatch(r"NQ([HMUZ])(\d)", old or "")
            real = None
            if m and re.fullmatch(r"NQ[HMUZ]\d", new or ""):
                mo = {"H": 3, "M": 6, "U": 9, "Z": 12}[m.group(1)]
                y = session_day(rs).year
                y = y - (y % 10) + int(m.group(2))
                tf = third_friday(y, mo)
                # older rule: next contract from the session of the Thursday 8 days before expiry; the real roll is
                # the session of the Monday before expiry (opens Sunday 18:00 New York)
                if session_day(rs) == tf - dt.timedelta(days=8) and front_month(tf - dt.timedelta(days=ROLL_DAYS)) == new \
                        and front_month(tf - dt.timedelta(days=ROLL_DAYS + 1)) == old:
                    p = tf - dt.timedelta(days=ROLL_DAYS + 1)
                    real = int(dt.datetime(p.year, p.month, p.day, 18, 0, tzinfo=NY).timestamp())
            if real is None:
                log.warning("rolls.json: entry %s %s -> %s is not a roll date: removed (no data changed)",
                            dt.datetime.fromtimestamp(rs, dt.timezone.utc).strftime("%d %b %Y %H:%M UTC"), old, new)
                continue
            clear.append((rs, min(real, now + 3600), real, old, new))
        for rs in bad:
            del self.rolls[rs]
        # rolls.json first: if it cannot be written, nothing is deleted (no second clean-up of data downloaded again)
        try:
            os.makedirs(self.folder, exist_ok=True)
            tmp = os.path.join(self.folder, "rolls.json.tmp")
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump({str(k): v for k, v in self.rolls.items()}, f)
            os.replace(tmp, os.path.join(self.folder, "rolls.json"))
        except OSError as e:
            log.error("rolls.json could not be written (%s): wrong contract roll kept, stored data not changed", e)
            return
        for rs, end, real, old, new in clear:
            if end <= rs:
                continue
            days = sorted({utc_day(t) for t in range(rs, end, 3600)} | {utc_day(end - 1)})
            for d in days:  # the whole of each day is in memory before it is written again
                if d not in self.loaded:
                    self.loaded.add(d)
                    self.st.load_day(self.folder, d)
            self.st.clear(rs, end)
            for d in days:
                self.st.save_day(self.folder, d)
                d0 = day_start(d)
                with self.st.lock:
                    left = any(d0 <= t < d0 + 86400 for t in self.st.bars) or any(b > d0 and a < d0 + 86400 for a, b in self.st.cov)
                if not left:  # nothing left in that day: its old file goes (downloaded again when asked)
                    try:
                        os.remove(os.path.join(self.folder, d + ".json.gz"))
                    except OSError:
                        pass
                self.cloud_days.discard(d)  # copied to the phone server again with the right contract
            log.warning("contract roll %s -> %s was stored for %s by the older rule; CME rolls on %s. Data from then dropped and downloaded again for %s",
                        old, new, dt.datetime.fromtimestamp(rs, NY).strftime("%a %d %b %H:%M"),
                        dt.datetime.fromtimestamp(real, NY).strftime("%a %d %b %H:%M New York"), old)
        if clear and self.cloud:
            try:
                with open(os.path.join(self.folder, "cloud-days.txt"), "w", encoding="utf-8") as f:
                    f.write("\n".join(sorted(self.cloud_days)))
            except OSError:
                pass

    def update_rolls(self):
        """work out the offsets still missing; True when one was added."""
        self.rolls_try = clock()
        added = False
        for rs in self.roll_starts():
            if rs in self.rolls or self.args.mock:
                continue
            try:
                r = self.roll_offset(rs)
            except Exception as e:
                log.error("contract roll: %s", str(e).replace(self.key or "\0", "***"))
                r = None
            if r is None:
                log.warning("contract roll %s: price difference not known yet; older sessions not adjusted (tried again in 10 min)",
                            dt.datetime.fromtimestamp(rs, dt.timezone.utc).strftime("%d %b"))
                continue
            self.rolls[rs] = r
            added = True
            log.info("contract roll %s -> %s: older sessions shifted %+.2f points in NQ Flow", r[1], r[2], r[0])
        if added:
            try:
                os.makedirs(self.folder, exist_ok=True)
                with open(os.path.join(self.folder, "rolls.json"), "w", encoding="utf-8") as f:
                    json.dump({str(k): v for k, v in self.rolls.items()}, f)
            except OSError:
                pass
        return added

    # ---- live records (Databento thread)
    def on_trade(self, t_ns, price, size, side, key):
        s = self.st.add(t_ns, price, size, side, key)
        self.last_ts = t_ns
        self.last_rec = time.time()
        if self.caught_up.is_set():  # replayed trades are stored, not streamed
            self.broadcast({"op": "trade", "t": t_ns // 1_000_000, "p": price, "q": size, "s": s, "a": key})

    def on_depth(self, t_ns, bids, asks):
        self.depth = {"op": "depth", "t": t_ns // 1_000_000, "b": bids, "a": asks}
        now = clock()
        if now - self.depth_sent >= 0.25:  # at most 4 a second
            self.depth_sent = now
            self.broadcast(self.depth)

    def replay_start(self, sym):
        """live replay starts at the end of the newest covered span (whole minute), at most 23 h back,
        and not before the first session of contract sym (older hours of a roll day come from historical)."""
        now = int(clock())
        floor = int(now - self.args.replay_hours * 3600) // 60 * 60
        with self.st.lock:
            ends = [b for a, b in self.st.cov if b > floor]
        s = max([floor] + [e // 60 * 60 for e in ends])
        s = max(s, -(-self.replay_min // 60) * 60)  # Databento said its replay starts later (weekend, gateway restart)
        for _ in range(3):
            if front_month(session_day(s)) == sym:
                break
            s = next_session_start(s)
        with self.st.lock:
            self.st.grp = None  # an event left open at a disconnect is rebuilt by the replay
            self.st.last_px = None
            self.st.clear(s, now + 3600)  # the part-built minute is rebuilt from the replay
            self.live_from = s  # set under the lock: a historical merge never lands inside the replay
        self.last_ts = 0
        return s

    def start_live(self):
        import databento as db

        def replay_too_old(m):
            """'Invalid start time. Must be 2026-12-05T08:15:00Z or later, or 0': the gateway's replay buffer starts
            later (weekend, gateway restart). The next connection starts at that minute (earlier part from historical)."""
            g = re.search(r"start time.*?(\d{4}-\d\d-\d\d)[T ](\d\d:\d\d(?::\d\d)?)", m, re.I)
            if not g:
                return False
            try:
                t = dt.datetime.fromisoformat(g.group(1) + "T" + g.group(2)).replace(tzinfo=dt.timezone.utc).timestamp()
            except ValueError:
                return False
            t = int(t) + (1 if "." in m[g.end():g.end() + 2] else 0)  # a fraction of a second after the named second
            self.replay_min = max(self.replay_min, -(-t // 60) * 60)
            return True

        def run():
            while True:
                start = None
                sym = self.symbol = front_month()
                client = None
                book = None
                book_i0 = self.book_i
                try:
                    self.caught_up.clear()
                    if self.roll_pending() and clock() - self.rolls_try > 60:
                        self.update_rolls()
                    start = self.replay_start(sym)
                    self.live_from = start
                    t_start = self.last_rec = time.time()
                    client = db.Live(key=self.key)
                    client.subscribe(dataset=DATASET, schema="trades", stype_in="raw_symbol", symbols=[sym], start=start * 1_000_000_000)
                    # order book: 10 levels if the plan has it, else top of book, else none
                    book = self.books[self.book_i] if self.book_i < len(self.books) else None

                    def not_authorized(m):
                        """plan without this book schema: next connection uses the next one down."""
                        if book and "not authorized" in m.lower() and book in m.lower() and self.books[self.book_i] == book:
                            self.book_i += 1
                            nxt = self.books[self.book_i] if self.book_i < len(self.books) else None
                            log.warning("Databento plan has no %s data: using %s", book, nxt or "trades only (no order book)")
                            return True
                        return False

                    book and client.subscribe(dataset=DATASET, schema=book, stype_in="raw_symbol", symbols=[sym])


                    def cb(r):
                        try:
                            if isinstance(r, db.TradeMsg):
                                if r.size > 0 and r.price != db.UNDEF_PRICE:
                                    self.on_trade(r.ts_event, r.price / 1e9, int(r.size), side_of(r.side), str(r.ts_event))
                            elif isinstance(r, (db.MBP10Msg, db.MBP1Msg)):
                                bids, asks = [], []
                                for lv in r.levels:
                                    if lv.bid_px != db.UNDEF_PRICE and lv.bid_sz > 0:
                                        bids.append([lv.bid_px / 1e9, int(lv.bid_sz), int(lv.bid_ct)])
                                    if lv.ask_px != db.UNDEF_PRICE and lv.ask_sz > 0:
                                        asks.append([lv.ask_px / 1e9, int(lv.ask_sz), int(lv.ask_ct)])
                                self.on_depth(r.ts_event, bids, asks)
                            elif isinstance(r, db.ErrorMsg):
                                m = str(getattr(r, "err", ""))
                                if not_authorized(m):
                                    pass
                                elif replay_too_old(m):
                                    log.info("Databento replay starts at %s UTC: next connection replays from there (earlier part from historical)",
                                             dt.datetime.fromtimestamp(self.replay_min, dt.timezone.utc).strftime("%d %b %H:%M"))
                                else:
                                    log.error("Databento: %s", m)
                            elif isinstance(r, db.SystemMsg):
                                m = str(getattr(r, "msg", ""))
                                c = getattr(r, "code", None)
                                if getattr(c, "name", None) == "REPLAY_COMPLETED" or c == getattr(db.SystemCode, "REPLAY_COMPLETED", -1):
                                    if "mbp" not in m.lower() and "tbbo" not in m.lower():  # the trades replay (the book has none)
                                        log.info("Databento: trades replay done")
                                        self.caught_up.set()
                        except Exception:
                            log.exception("record")

                    client.add_callback(cb)
                    client.start()
                    log.info("live: %s trades + %s (replay from %s UTC)", sym, {"mbp-10": "10-level book", "tbbo": "top of book (with each trade)", "mbp-1": "top of book"}.get(book, "no book"),
                             dt.datetime.fromtimestamp(start, dt.timezone.utc).strftime("%d %b %H:%M"))
                    self.db_ok = True
                    self.broadcast(self.hello())
                    while client.is_connected():
                        time.sleep(1)
                        if not self.caught_up.is_set() and time.time() - t_start > 120 and time.time() - self.last_rec > 15:
                            log.info("no replay message from Databento; replay taken as done")
                            self.caught_up.set()
                        with self.st.lock:  # covered up to now once replayed, before that up to the last replayed minute
                            end = int(clock()) - 1 if self.caught_up.is_set() else self.last_ts // 1_000_000_000 // 60 * 60
                            add_span(self.st.cov, self.live_from, end)
                        self.st.flush(idle=0.5)
                        if front_month() != sym:
                            log.info("contract roll %s -> %s", sym, front_month())
                            break
                    log.warning("Databento connection closed")
                except Exception as e:
                    msg = str(e).replace(self.key or "\0", "***")
                    if replay_too_old(msg):
                        log.info("Databento replay starts at %s UTC: next connection replays from there",
                                 dt.datetime.fromtimestamp(self.replay_min, dt.timezone.utc).strftime("%d %b %H:%M"))
                    elif not (book and "not_authorized" in locals() and not_authorized(msg)):
                        log.error("Databento live: %s", msg)
                    if "authentication" in msg.lower() or "license" in msg.lower() or "entitle" in msg.lower():
                        log.error("Check the API key in key.txt and that live CME data is activated in your Databento account.")
                finally:
                    try:
                        client and client.stop()
                    except Exception:
                        pass
                    self.live_from = None
                    self.caught_up.set()
                    if self.db_ok:
                        self.db_ok = False
                        self.broadcast({"op": "status", "db": False})
                time.sleep(3 if self.book_i != book_i0 or (start is not None and self.replay_min > start) else 10)
                log.info("reconnecting to Databento ...")

        threading.Thread(target=run, daemon=True, name="databento").start()

    # ---- historical gaps
    def hist_available(self):
        import databento as db
        if clock() - self.hist_checked > 600:
            r = db.Historical(key=self.key).metadata.get_dataset_range(dataset=DATASET)
            end = (r.get("schema", {}).get("trades") or {}).get("end") or r.get("end")
            self.hist_end = int(dt.datetime.fromisoformat(str(end).replace("Z", "+00:00")).timestamp())
            self.hist_checked = clock()
        return self.hist_end

    def fetch(self, a, b):
        """download trades for [a, b) seconds (whole minutes) from Databento historical."""
        import databento as db
        end = self.hist_available()
        b = min(b, end // 60 * 60)
        if b - a < 60:
            return
        client = db.Historical(key=self.key)
        n = 0
        t = a
        while t < b:  # by UTC day, split at the session start when the front month changes
            u = min(b, day_start(utc_day(t)) + 86400)
            sym = front_month(session_day(t))
            ns = next_session_start(t)
            if ns < u and front_month(session_day(ns)) != sym:
                u = ns
            log.info("history %s %s to %s UTC ...", sym, dt.datetime.fromtimestamp(t, dt.timezone.utc).strftime("%d %b %H:%M"),
                     dt.datetime.fromtimestamp(u, dt.timezone.utc).strftime("%d %b %H:%M"))
            store = client.timeseries.get_range(dataset=DATASET, schema="trades", symbols=[sym], stype_in="raw_symbol",
                                                start=t * 1_000_000_000, end=min(u + 1, end) * 1_000_000_000)
            tmp = Store(self.args.keep_days)  # built apart, then merged in one step (live data keeps flowing)
            for r in store:
                if isinstance(r, db.TradeMsg) and r.size > 0 and r.price != db.UNDEF_PRICE:
                    tmp.add(r.ts_event, r.price / 1e9, int(r.size), side_of(r.side), str(r.ts_event))
                    n += 1
            tmp.flush()
            tmp.compact(u + 60)
            with self.st.lock:
                v = u if self.live_from is None else min(u, self.live_from)  # live may have started meanwhile
                if v > t:
                    self.st.clear(t, v)
                    self.st.bars.update({k: x for k, x in tmp.bars.items() if t <= k < v})
                    old = (clock() - RECENT) * 1000  # same rule as trim(): small prints only for the last 30 h (memory)
                    self.st.prints.extend(p for p in tmp.prints if t * 1000 <= p[0] < v * 1000 and (p[2] >= PRINT_MIN or p[0] >= old))
                    if self.cloud and v > clock() - CLOUD_DAYS * 86400:
                        self.st.dirty.update(k for k in tmp.bars if t <= k < v)
                        self.st.new_prints.extend(p for p in tmp.prints if t * 1000 <= p[0] < v * 1000 and p[2] >= PRINT_MIN)
                    self.st.fills.extend(f for f in tmp.fills if t * 1000 <= f[0] < v * 1000)
                    add_span(self.st.cov, t, v)
            t = u
        self.st.sort()
        self.st.compact(b)
        for d in sorted({utc_day(x) for x in range(a, b, 3600)} | {utc_day(b - 1)}):
            self.loaded.add(d)
            self.st.save_day(self.folder, d)
        log.info("history: %d trades", n)

    async def ensure(self, since, upto, bg=False):
        """download the parts of [since, upto) not yet stored (older than the live span)."""
        now = int(clock())
        since = max(since // 60 * 60, now - self.args.keep_days * 86400)
        lim = self.live_from if self.live_from is not None else now
        upto = min(upto, lim)
        if upto <= since:
            return
        loop = asyncio.get_running_loop()
        for t in range(since - since % 86400, upto, 86400):  # stored days first
            d = utc_day(t)
            if d not in self.loaded:
                self.loaded.add(d)
                await loop.run_in_executor(None, self.st.load_day, self.folder, d)
                self.cloud_mark(d)
        if self.args.mock:
            return
        if bg:
            while self.app_wait:
                await asyncio.sleep(0.5)
        else:
            self.app_wait += 1
        try:
            await self._ensure_locked(since, upto, lim, loop)
        finally:
            if not bg:
                self.app_wait -= 1

    async def _ensure_locked(self, since, upto, lim, loop):
        with self.st.lock:
            if not any(y - x >= 60 for x, y in gaps(self.st.cov, since, upto)):
                return  # stored already: answered at once, even while another day downloads
        async with self.hist_lock:
            with self.st.lock:
                todo = [[a // 60 * 60, -(-b // 60) * 60] for a, b in gaps(self.st.cov, since, upto) if b - a >= 60]
            for a, b in todo:
                try:
                    await loop.run_in_executor(None, self.fetch, a, min(b, lim))
                except Exception as e:
                    log.error("history: %s", str(e).replace(self.key or "\0", "***"))
                    return

    # ---- WebSocket server
    def check_origin(self, connection, request):
        """only NQ Flow's site may connect (other web pages are refused before the WebSocket opens)."""
        try:
            origin = request.headers.get("Origin")
        except Exception:  # Origin given twice
            origin = None
        if not (origin in ALLOWED_ORIGINS or (self.args.allow_origin and origin == self.args.allow_origin)):
            log.warning("refused a connection from %s", origin or "an unknown page")
            return connection.respond(403, "origin not allowed\n")
        # on a server: the link carries a private token (?t=...); without it the connection is refused
        if self.token:
            try:
                from urllib.parse import urlsplit, parse_qs
                t = (parse_qs(urlsplit(getattr(request, "path", "") or "").query).get("t") or [""])[0]
            except Exception:
                t = ""
            if not hmac.compare_digest(t.encode(), self.token.encode()):
                log.warning("refused a connection without the right token")
                return connection.respond(403, "token not valid\n")
        return None

    async def handler(self, ws):
        self.clients.add(ws)
        log.info("app connected (%d open)", len(self.clients))
        pinger = asyncio.ensure_future(self.pings(ws))
        try:
            async for raw in ws:
                try:
                    m = json.loads(raw)
                except ValueError:
                    continue
                if not isinstance(m, dict):
                    continue
                op = m.get("op")
                if op == "hello":
                    await self._send(ws, json.dumps(self.hello()))
                    if self.depth:
                        await self._send(ws, json.dumps(self.depth))
                elif op == "history":
                    asyncio.ensure_future(self.answer_history(ws, m))
                elif op == "prints":
                    asyncio.ensure_future(self.answer_prints(ws, m))
        except Exception:
            pass
        finally:
            pinger.cancel()
            self.clients.discard(ws)
            log.info("app disconnected (%d open)", len(self.clients))

    async def ready(self, since, upto):
        """True when [since, upto) is stored. Waits up to 25 s (NQ Flow gives up after 30 s and asks again);
        a download that takes longer goes on in the background and the next request is answered from it."""
        loop = asyncio.get_running_loop()
        t0 = loop.time()
        try:
            await asyncio.wait_for(asyncio.shield(asyncio.ensure_future(self.ensure(since, upto))), timeout=25)
        except asyncio.TimeoutError:
            log.info("still downloading %s; NQ Flow will ask again", utc_day(since))
            return False
        lf = self.live_from
        if not self.caught_up.is_set() and lf is not None and upto > lf:  # live replay still filling the last hours
            left = 25 - (loop.time() - t0)
            if left <= 0 or not await loop.run_in_executor(None, self.caught_up.wait, left):
                return False
        return True

    async def prefetch(self):
        """download the stored days that are missing, newest first, one day at a time (first run: a few minutes)."""
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(None, self.caught_up.wait, 120)
        today = day_start(utc_day(clock()))
        for back in range(1, self.args.keep_days + 1):
            d0 = today - back * 86400
            try:
                await self.ensure(d0, d0 + 86400, bg=True)
            except Exception as e:
                log.error("history: %s", str(e).replace(self.key or "\0", "***"))
            await asyncio.sleep(0.5)  # requests from NQ Flow go first
        log.info("stored days up to date (%d days)", self.args.keep_days)

    async def pings(self, ws):
        while True:
            await asyncio.sleep(15)
            await self._send(ws, '{"op":"ping"}')

    async def answer_history(self, ws, m):
        try:
            since, upto = int(m.get("since") or 0), int(m.get("upto") or 0)
        except (TypeError, ValueError, OverflowError):
            return
        upto = min(upto, int(clock()) + 120)
        since = max(since, upto - (self.args.keep_days + 1) * 86400)
        if not await self.ready(since, upto):
            return
        rows = await asyncio.get_running_loop().run_in_executor(None, self.st.rows, since, upto)
        # parts that could not be downloaded (Databento error): NQ Flow says so and asks again later
        miss = []
        if not self.args.mock:
            now = int(clock())
            a = max(since, now - self.args.keep_days * 86400 + 3600) // 60 * 60
            b = min(upto, now - 120, self.live_from if self.live_from is not None else now) // 60 * 60
            with self.st.lock:
                miss = [[x, y] for x, y in gaps(self.st.cov, a, b) if y - x >= 120] if b > a else []
            miss and log.warning("history not complete: %d part(s) missing; NQ Flow asks again in a minute", len(miss))
        msg = {"op": "bars", "id": m.get("id"), "rows": rows}
        miss and msg.update(miss=miss)
        await self._send(ws, json.dumps(msg, separators=(",", ":")))

    async def answer_prints(self, ws, m):
        try:
            s, u = int(m.get("since") or 0), int(m.get("upto") or 0)
            minq = float(m.get("minq") or 0)
        except (TypeError, ValueError, OverflowError):
            return
        if not await self.ready(s // 1000, min(u // 1000, int(clock()) + 120)):
            return
        self.st.flush(idle=0.5)
        rows = self.st.big(s, u, minq, m.get("mode", "agg"))
        await self._send(ws, json.dumps({"op": "prints", "id": m.get("id"), "rows": rows}, separators=(",", ":")))

    async def housekeeping(self):
        loop = asyncio.get_running_loop()
        k = 0
        while True:
            await asyncio.sleep(60)
            k += 1
            now = clock()
            self.st.compact(int(now) // 60 * 60 - 60)
            if not self.args.mock and self.roll_pending() and now - self.rolls_try > 600:
                try:
                    if await loop.run_in_executor(None, self.update_rolls):
                        self.broadcast(self.hello())  # NQ Flow reloads with the older contract adjusted
                except Exception as e:
                    log.error("contract roll: %s", e)
            if k % 5 and utc_day(now) == utc_day(now - 60):
                continue  # saved every 5 minutes, and when the UTC day changes
            for d in {utc_day(now), utc_day(now - 360)}:
                self.loaded.add(d)
                try:
                    await loop.run_in_executor(None, self.st.save_day, self.folder, d)
                except Exception as e:
                    log.error("save %s: %s", d, e)
            self.st.trim(self.folder)

    # ---- cloud copy for NQ Flow on the phone (personal use: read only with the token on the user's own devices)
    def cloud_start(self):
        p = self.args.cloud_file or os.path.join(HERE, "cloud.txt")
        if (self.args.mock and not self.args.cloud_file) or not os.path.exists(p):
            return
        try:
            with open(p, encoding="utf-8-sig") as f:
                k = f.read().strip()
        except (OSError, UnicodeError, ValueError):
            k = ""
        if not (16 <= len(k) <= 64 and k.isalnum()):
            log.warning("cloud.txt is not valid: phone copy off")
            return
        self.cloud = k
        try:
            with open(os.path.join(self.folder, "cloud-days.txt"), encoding="utf-8") as f:
                self.cloud_days = {x.strip() for x in f if len(x.strip()) == 10}
        except (OSError, UnicodeError, ValueError):
            pass
        threading.Thread(target=self.cloud_loop, daemon=True, name="cloud").start()
        log.info("phone copy on: data goes to your NQ Flow server every 2 s")

    def cloud_mark(self, day):
        """a day read from disk and not yet in the cloud: copy it (last CLOUD_DAYS days only)."""
        if not self.cloud or day in self.cloud_days or day_start(day) + 86400 < clock() - CLOUD_DAYS * 86400:
            return
        d0 = day_start(day)
        with self.st.lock:
            self.st.dirty.update(t for t in self.st.bars if d0 <= t < d0 + 86400)
            self.st.new_prints.extend(p for p in self.st.prints if d0 * 1000 <= p[0] < (d0 + 86400) * 1000 and p[2] >= max(PRINT_MIN, CLOUD_MINQ))

    def cloud_post(self, body):
        import urllib.request
        req = urllib.request.Request(SUPA + "fx_cme_put", data=json.dumps(body, separators=(",", ":"), allow_nan=False).encode(),
                                     headers={"apikey": SUPA_KEY, "Content-Type": "application/json"}, method="POST")
        with urllib.request.urlopen(req, timeout=20) as r:
            r.read()

    def cloud_loop(self):
        fails = 0
        while True:
            time.sleep(min(60, 2 * 2 ** fails))  # server busy or offline: wait longer each time (up to 1 min)
            try:
                self.cloud_push()
                fails = 0
            except Exception as e:
                fails = min(fails + 1, 5)
                if time.time() - self.cloud_err > 60:
                    self.cloud_err = time.time()
                    log.warning("phone copy: %s (retrying)", str(e)[:120])

    def cloud_push(self):
        now = clock()
        # history goes slowly in small parts (30 minutes / 500 prints every 6 s) so the server stays light;
        # minutes of the last 10 min always go at once
        slow = now - getattr(self, "cloud_bulk", 0) >= 6
        np_ = 500 if slow else 50
        with self.st.lock:
            mins = self.st.dirty
            self.st.dirty = set()
            prints = self.st.new_prints[:np_]
            del self.st.new_prints[:np_]
        cut = now - CLOUD_DAYS * 86400
        recent = sorted((m for m in mins if m >= now - 600), reverse=True)
        live = recent[:20]
        old = sorted((m for m in mins if cut <= m < now - 600), reverse=True)
        nold = 30 if slow else 0
        batch = live + old[:nold]
        rest = set(recent[20:]) | set(old[nold:])
        if slow and (old or len(prints) >= 50):
            self.cloud_bulk = now
        rows = self.st.rows_for(batch)
        d = self.depth
        quote = {"t": d["t"], "b": d["b"][:1], "a": d["a"][:1]} if d and d.get("b") and d.get("a") else None
        # contract roll offsets go with every push (the phone shifts the older contract the same way)
        rolls = {"adj": self.adj(), "roll": self.roll_pending()}
        quote = dict(quote, **rolls) if quote else (rolls if now - getattr(self, "cloud_adj", 0) >= 10 else None)
        quote is not None and setattr(self, "cloud_adj", now)
        # nothing new: still a sign of life every 10 s (quiet market, daily break), so the phone knows the laptop is on
        if not rows and not prints and now - getattr(self, "cloud_last", 0) < (2 if quote else 10):
            with self.st.lock:
                self.st.dirty |= rest
            return
        try:
            self.cloud_post({"k": self.cloud, "sym": self.symbol, "bars": rows, "prints": prints, "quote": quote})
        except Exception as e:
            import urllib.error
            refused = isinstance(e, ValueError) or (isinstance(e, urllib.error.HTTPError) and 400 <= e.code < 500 and e.code not in (401, 403, 408, 429))
            self.cloud_bad = getattr(self, "cloud_bad", 0) + 1 if refused else 0
            with self.st.lock:
                if self.cloud_bad >= 3:  # the server keeps refusing this batch: drop it so later data still goes
                    self.st.dirty |= rest
                    self.cloud_bad = 0
                    log.warning("phone copy: %d minutes / %d prints refused by server, skipped", len(batch), len(prints))
                else:  # try again next time
                    self.st.dirty |= set(batch) | rest
                    self.st.new_prints[:0] = prints
            raise
        self.cloud_bad = 0
        self.cloud_last = now
        with self.st.lock:
            self.st.dirty |= rest
            left = {utc_day(m) for m in self.st.dirty} | {utc_day(p[0] // 1000) for p in self.st.new_prints}
        if not self.cloud_ok:
            self.cloud_ok = True
            log.info("phone copy: connected")
        # finished days with nothing left to send: remembered, not sent again after a restart
        done = {utc_day(m) for m in batch if day_start(utc_day(m)) + 86400 < now - 7200} - left - self.cloud_days
        if done:
            self.cloud_days |= done
            try:
                with open(os.path.join(self.folder, "cloud-days.txt"), "w", encoding="utf-8") as f:
                    f.write("\n".join(sorted(self.cloud_days)))
            except OSError:
                pass

    async def main(self):
        import websockets
        self.loop = asyncio.get_running_loop()
        self.hist_lock = asyncio.Lock()
        now = clock()
        self.load_rolls()
        for d in (utc_day(now - 86400), utc_day(now)):  # older days are read when the app asks for them
            self.loaded.add(d)
            self.st.load_day(self.folder, d)
        self.cloud_start()
        self.drop_wrong_rolls()
        for d in (utc_day(now - 86400), utc_day(now)):
            self.cloud_mark(d)
        if self.args.mock:
            self.caught_up.set()
            threading.Thread(target=self.mock_feed, daemon=True).start()
        else:
            self.start_live()
            asyncio.ensure_future(self.prefetch())
        asyncio.ensure_future(self.housekeeping())
        try:
            server = await websockets.serve(self.handler, self.args.host, self.args.port, max_size=2 ** 20,
                                            process_request=self.check_origin)
        except OSError:
            raise SystemExit("Port %d is in use: the relay is probably already running in another window." % self.args.port)
        async with server:
            log.info("relay ready on ws://127.0.0.1:%d  (contract %s)%s", self.args.port, self.symbol, "  MOCK DATA" if self.args.mock else "")
            if self.args.public_url:
                log.info("server mode: NQ Flow connects through %s (private link printed by setup)", self.args.public_url)
            else:
                log.info("open NQ Flow on this PC: https://kaskary81.github.io/eurusd-flow/#cme=ws://127.0.0.1:%d", self.args.port)
            await asyncio.Future()

    # ---- mock feed: random NQ-like trades and book, for checking the app without Databento
    def mock_feed(self):
        rnd = random.Random(7)
        p = 21000.0
        t = int(clock() - 6 * 3600) // 60 * 60
        self.live_from = t
        tn = t * 1_000_000_000
        while tn < clock() * 1e9:
            p = round((p + rnd.choice([-TICK, 0, TICK])) / TICK) * TICK
            self.st.add(tn, p, rnd.choice([1, 1, 2, 3, 5, 8, 20, 60]), rnd.choice([1, -1]), str(tn))
            tn += int(rnd.uniform(0.2, 2.0) * 1e9)
        self.st.flush()
        self.st.compact(int(clock()) // 60 * 60)
        while True:
            time.sleep(rnd.uniform(0.05, 0.4))
            tn = int(clock() * 1e9)
            p = round((p + rnd.choice([-TICK, 0, 0, TICK])) / TICK) * TICK
            for _ in range(rnd.choice([1, 1, 2])):
                self.on_trade(tn, p, rnd.choice([1, 1, 2, 3, 5, 10, 40]), rnd.choice([1, -1]), str(tn))
            nl = self.args.mock_levels
            self.on_depth(tn, [[p - TICK * (i + 1), rnd.randint(5, 60), rnd.randint(1, 20)] for i in range(nl)],
                          [[p + TICK * i, rnd.randint(5, 60), rnd.randint(1, 20)] for i in range(nl)])
            with self.st.lock:
                add_span(self.st.cov, self.live_from, int(clock()) - 1)
            self.st.flush(idle=0.5)


def main():
    ap = argparse.ArgumentParser(description="NQ Flow CME relay (Databento)")
    ap.add_argument("--port", type=int, default=8765)
    ap.add_argument("--host", default="127.0.0.1", help="address to listen on (server: 127.0.0.1 behind Caddy HTTPS)")
    ap.add_argument("--token-file", default=None, help="private token file; when present every connection must carry ?t=<token> (default: token.txt next to this file, if there)")
    ap.add_argument("--public-url", default=None, help="server address shown in the log (no token)")
    ap.add_argument("--keep-days", type=int, default=30, help="days kept in memory and on disk (default 30)")
    ap.add_argument("--data", default=None, help="folder for the stored days (default: data, or data-mock with --mock)")
    ap.add_argument("--mock", action="store_true", help="random data instead of Databento (to test the app)")
    ap.add_argument("--allow-origin", default=None, help=argparse.SUPPRESS)  # tests only
    ap.add_argument("--test-shift", type=float, default=0.0, help=argparse.SUPPRESS)  # tests only
    ap.add_argument("--replay-hours", type=float, default=23.0, help=argparse.SUPPRESS)  # tests only
    ap.add_argument("--mock-levels", type=int, default=10, help=argparse.SUPPRESS)  # tests only: book levels in mock
    ap.add_argument("--cloud-file", default=None, help=argparse.SUPPRESS)  # tests only: push key file
    args = ap.parse_args()
    if not args.data:
        args.data = os.path.join(HERE, "data-mock" if args.mock else "data")
    global SHIFT
    SHIFT = args.test_shift
    logging.basicConfig(level=logging.INFO, format="%(asctime)s  %(message)s", datefmt="%H:%M:%S")
    logging.getLogger("websockets").setLevel(logging.WARNING)
    logging.getLogger("databento").setLevel(logging.WARNING)
    r = Relay(args)
    if not args.mock:
        try:
            import databento  # noqa: F401
        except ImportError:
            raise SystemExit("Python package databento is missing. Run start_relay.bat, or: pip install databento websockets")
        r.load_key()
    try:
        asyncio.run(r.main())
    except KeyboardInterrupt:
        r.st.flush()
        r.st.save_day(r.folder, utc_day(clock()))
        print("relay stopped")


if __name__ == "__main__":
    main()
