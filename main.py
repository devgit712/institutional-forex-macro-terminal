"""Institutional Forex & Macro Intelligence Engine.
Data-integrity rules: no hard-coded keys, no simulated values, missing data is NULL (shown as N/A, never zero),
and a failed or empty provider response never overwrites data that was already stored."""
import asyncio, itertools, os, re, sqlite3, time
import xml.etree.ElementTree as ET
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional
import httpx
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
from apscheduler.schedulers.asyncio import AsyncIOScheduler
try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

# ============================ 1. CONFIGURATION ============================
FRED_API_KEY = os.getenv("FRED_API_KEY", "").strip()
TWELVE_DATA_API_KEY = (os.getenv("TWELVE_DATA_API_KEY") or os.getenv("TWELVEDATA_API_KEY") or "").strip()
DB_PATH = os.getenv("DB_PATH", "macro_intelligence.db")
UA = "Mozilla/5.0 (macro-terminal/1.0)"
CURRENCIES = ["USD", "GBP", "EUR", "AUD", "NZD"]

# key -> (FRED series, kind, cadence). kind: yield = change in bps, level = change in %
FRED_SERIES = {
    "US02Y": ("DGS2", "yield", "daily"), "US10Y": ("DGS10", "yield", "daily"), "SPREAD_10_2": ("T10Y2Y", "yield", "daily"),
    "REAL_10Y": ("DFII10", "yield", "daily"), "BREAKEVEN_10Y": ("T10YIE", "yield", "daily"), "HY_SPREAD": ("BAMLH0A0HYM2", "yield", "daily"),
    "DE10Y": ("IRLTLT01DEM156N", "yield", "monthly"), "GB10Y": ("IRLTLT01GBM156N", "yield", "monthly"), "AU10Y": ("IRLTLT01AUM156N", "yield", "monthly"),
    "NZ10Y": ("IRLTLT01NZM156N", "yield", "monthly"), "JP10Y": ("IRLTLT01JPM156N", "yield", "monthly"), "US_CPI": ("CPIAUCSL", "level", "monthly"),
    "FRED_DXY": ("DTWEXBGS", "level", "daily"), "FRED_VIX": ("VIXCLS", "level", "daily"), "FRED_SPX": ("SP500", "level", "daily"),
    "FRED_NDX": ("NASDAQ100", "level", "daily"), "FRED_US30": ("DJIA", "level", "daily"), "FRED_WTI": ("DCOILWTICO", "level", "daily"),
}
# Free Twelve Data plan = 800 credits/day. 5 pairs every 10 min = 720/day.
TD_PAIRS = ["EUR/USD", "GBP/USD", "AUD/USD", "NZD/USD", "USD/JPY"]
YAHOO = {"DXY": "DX-Y.NYB", "US30": "^DJI", "SPX": "^GSPC", "NDX": "^NDX", "VIX": "^VIX", "XAU/USD": "GC=F", "WTI/USD": "CL=F"}
FALLBACKS = {"DXY": "FRED_DXY", "VIX": "FRED_VIX", "SPX": "FRED_SPX", "NDX": "FRED_NDX", "US30": "FRED_US30", "WTI/USD": "FRED_WTI"}
RSS = [("Federal Reserve", "https://www.federalreserve.gov/feeds/press_monetary.xml"), ("ECB", "https://www.ecb.europa.eu/rss/press.xml"),
       ("Bank of England", "https://www.bankofengland.co.uk/rss/news"), ("RBA", "https://www.rba.gov.au/rss/rss-cb-media-releases.xml"),
       ("BIS", "https://www.bis.org/doclist/cbspeeches.rss"), ("BBC Business", "https://feeds.bbci.co.uk/news/business/rss.xml"),
       ("CNBC Economy", "https://www.cnbc.com/id/20910258/device/rss/rss.html"), ("The Economist", "https://www.economist.com/finance-and-economics/rss.xml"),
       ("Bloomberg Economics", "https://feeds.bloomberg.com/economics/news.rss")]
COT = {"EUR": "EURO FX - %", "GBP": "BRITISH POUND%", "AUD": "AUSTRALIAN DOLLAR%", "NZD": "NEW ZEALAND DOLLAR%", "JPY": "JAPANESE YEN%", "USD": "USD INDEX%"}
# MANUAL entries: not fetched from any official feed. Check against the central banks and edit here.
CENTRAL_BANKS = {
    "USD": {"bank": "Federal Reserve (Fed)", "rate": 4.25}, "GBP": {"bank": "Bank of England (BoE)", "rate": 4.00},
    "EUR": {"bank": "European Central Bank (ECB)", "rate": 2.75}, "AUD": {"bank": "Reserve Bank of Australia (RBA)", "rate": 4.85},
    "NZD": {"bank": "Reserve Bank of New Zealand (RBNZ)", "rate": 3.00}, "JPY": {"bank": "Bank of Japan (BoJ)", "rate": 1.50},
}
for _v in CENTRAL_BANKS.values():
    _v.update(source="MANUAL (not auto-verified)")

app = FastAPI(title="Institutional Forex & Macro Intelligence Engine")
app.add_middleware(CORSMiddleware, allow_origins=["http://localhost:8000", "http://127.0.0.1:8000"], allow_methods=["GET", "POST"], allow_headers=["*"])

def iso(dt: Optional[datetime] = None) -> str:
    return (dt or datetime.now(timezone.utc)).isoformat(timespec="seconds")

def parse_ts(s: Optional[str]) -> Optional[datetime]:
    try:
        d = datetime.fromisoformat(str(s).replace("Z", "+00:00"))
        return d if d.tzinfo else d.replace(tzinfo=timezone.utc)
    except (ValueError, TypeError):
        return None

def safe_err(e: Exception) -> str:
    s = f"{type(e).__name__}: {e}"
    for k in (FRED_API_KEY, TWELVE_DATA_API_KEY):
        if k:
            s = s.replace(k, "***")
    return s[:200]

def db() -> sqlite3.Connection:
    c = sqlite3.connect(DB_PATH, timeout=30)
    c.row_factory = sqlite3.Row
    return c

# ============================ 2. DATABASE ============================
def init_db():
    c = db(); cur = c.cursor()
    cur.executescript("""
    CREATE TABLE IF NOT EXISTS market_snapshots (id INTEGER PRIMARY KEY AUTOINCREMENT, timestamp TEXT NOT NULL, symbol TEXT NOT NULL, value REAL NOT NULL, pct_change REAL);
    CREATE TABLE IF NOT EXISTS economic_events (event_id TEXT PRIMARY KEY, timestamp TEXT, currency TEXT, title TEXT, impact TEXT, previous TEXT, forecast TEXT, actual TEXT, surprise_score REAL, interpretation TEXT);
    CREATE TABLE IF NOT EXISTS treasury_auctions (cusip TEXT PRIMARY KEY, issue_date TEXT, record_date TEXT, security_term TEXT, offering_amt REAL, bid_to_cover REAL, high_yield REAL, indirect_pct REAL, demand_rating TEXT, interpretation TEXT);
    CREATE TABLE IF NOT EXISTS currency_scores (id INTEGER PRIMARY KEY AUTOINCREMENT, timestamp TEXT NOT NULL, currency TEXT NOT NULL, economic_strength REAL, monetary_policy_strength REAL, bond_market_strength REAL, macro_composite REAL, fx_basket_strength REAL, market_confirmation TEXT);
    CREATE TABLE IF NOT EXISTS news_items (url TEXT PRIMARY KEY, source TEXT, title TEXT, published TEXT, fetched_at TEXT);
    CREATE TABLE IF NOT EXISTS cot_positions (report_date TEXT, ccy TEXT, longs REAL, shorts REAL, net REAL, open_interest REAL, PRIMARY KEY (report_date, ccy));
    CREATE TABLE IF NOT EXISTS feed_status (name TEXT PRIMARY KEY, state TEXT, rows INTEGER, message TEXT, last_attempt TEXT, last_success TEXT, duration_ms INTEGER);
    """)
    for table, col, typ in [("market_snapshots", "source", "TEXT"), ("market_snapshots", "mode", "TEXT"), ("market_snapshots", "unit", "TEXT"), ("market_snapshots", "obs", "TEXT"),
                            ("economic_events", "source", "TEXT")]:
        try:
            cur.execute(f"ALTER TABLE {table} ADD COLUMN {col} {typ}")
        except sqlite3.OperationalError:
            pass
    c.commit(); c.close()

def put(cur, now, sym, value, chg, source, mode, unit, obs):
    cur.execute("INSERT INTO market_snapshots (timestamp,symbol,value,pct_change,source,mode,unit,obs) VALUES (?,?,?,?,?,?,?,?)", (now, sym, value, chg, source, mode, unit, obs))

# ============================ 3. FEEDS ============================
FEEDS: Dict[str, Dict[str, Any]] = {}
def feed(name, label, category, cooldown):
    def deco(fn):
        FEEDS[name] = dict(label=label, category=category, cooldown=cooldown, fn=fn)
        return fn
    return deco

@feed("fred", "FRED: US yields, spreads, daily benchmarks", "Bonds & yields", 120)
async def f_fred(c):
    if not FRED_API_KEY:
        raise RuntimeError("FRED_API_KEY not set")
    got, failed = [], []
    async def one(label, sid, kind, cadence):
        try:
            r = await c.get("https://api.stlouisfed.org/fred/series/observations", params=dict(series_id=sid, api_key=FRED_API_KEY, file_type="json", sort_order="desc", limit=4), timeout=20)
            r.raise_for_status()
            obs = [o for o in r.json().get("observations", []) if o.get("value") not in (None, ".", "")]
            v = float(obs[0]["value"]); p = float(obs[1]["value"]) if len(obs) > 1 else None
            chg = None if p is None else (round((v - p) * 100, 2) if kind == "yield" else round((v - p) / p * 100, 3) if p else None)
            got.append((label, v, chg, "bps" if kind == "yield" else "%", obs[0]["date"], "MONTHLY" if cadence == "monthly" else "LAST CLOSE"))
        except Exception:
            failed.append(sid)
    await asyncio.gather(*(one(k, *v) for k, v in FRED_SERIES.items()))
    if got:
        conn = db(); cur = conn.cursor(); now = iso()
        for label, v, chg, unit, obs, mode in got:
            put(cur, now, label, v, chg, "FRED", mode, unit, obs)
        conn.commit(); conn.close()
    return len(got), (f"{len(failed)} series failed: {', '.join(failed)}" if failed else "")

@feed("twelvedata", "Twelve Data: FX pairs", "FX prices", 120)
async def f_td(c):
    if not TWELVE_DATA_API_KEY:
        raise RuntimeError("TWELVE_DATA_API_KEY not set")
    r = await c.get("https://api.twelvedata.com/quote", params=dict(symbol=",".join(TD_PAIRS), apikey=TWELVE_DATA_API_KEY), timeout=20)
    r.raise_for_status(); data = r.json()
    if data.get("status") == "error":
        raise RuntimeError(f"Twelve Data error {data.get('code')}: {data.get('message', '')[:100]}")
    rows, now = [], datetime.now(timezone.utc)
    for sym in TD_PAIRS:
        q = data.get(sym)
        if not isinstance(q, dict) or q.get("status") == "error" or not q.get("close"):
            continue
        t = datetime.fromtimestamp(int(q["timestamp"]), timezone.utc) if q.get("timestamp") else None
        mode = "LAST CLOSE" if q.get("is_market_open") is False else "LIVE" if t and (now - t) <= timedelta(minutes=15) else "DELAYED"
        rows.append((sym, float(q["close"]), float(q.get("percent_change") or 0), t))
    if rows:
        conn = db(); cur = conn.cursor()
        for sym, px, pct, t in rows:
            put(cur, iso(now), sym, px, pct, "Twelve Data", "LAST CLOSE" if (data[sym].get("is_market_open") is False) else ("LIVE" if t and (now - t) <= timedelta(minutes=15) else "DELAYED"), "%", iso(t) if t else None)
        conn.commit(); conn.close()
    return len(rows), ("" if len(rows) == len(TD_PAIRS) else f"only {len(rows)}/{len(TD_PAIRS)} pairs returned")

@feed("yahoo", "Yahoo Finance (unofficial): DXY, indices, VIX, gold and oil futures", "Market indices", 60)
async def f_yahoo(c):
    got, failed = [], []
    async def one(sym, ysym):
        try:
            r = await c.get(f"https://query1.finance.yahoo.com/v8/finance/chart/{ysym}", params=dict(interval="1d", range="2d"), timeout=15)
            r.raise_for_status()
            m = r.json()["chart"]["result"][0]["meta"]
            px, prev, t = float(m["regularMarketPrice"]), float(m.get("chartPreviousClose") or 0), m.get("regularMarketTime")
            ts = datetime.fromtimestamp(int(t), timezone.utc) if t else None
            mode = "DELAYED" if ts and datetime.now(timezone.utc) - ts < timedelta(minutes=20) else "LAST CLOSE"
            if px > 0:
                got.append((sym, px, round((px - prev) / prev * 100, 2) if prev else None, mode, iso(ts) if ts else None))
        except Exception:
            failed.append(sym)
    await asyncio.gather(*(one(s, y) for s, y in YAHOO.items()))
    if got:
        conn = db(); cur = conn.cursor(); now = iso()
        for sym, px, pct, mode, obs in got:
            put(cur, now, sym, px, pct, "Yahoo Finance", mode, "%", obs)
        conn.commit(); conn.close()
    return len(got), (f"failed: {', '.join(failed)}" if failed else "")

@feed("treasury", "US Treasury Fiscal Data: auction results", "Treasury auctions", 60)
async def f_treasury(c):
    r = await c.get("https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v1/accounting/od/auctions_query", params={"sort": "-record_date", "page[size]": 40}, timeout=20)
    r.raise_for_status()
    n, conn = 0, db(); cur = conn.cursor()
    f = lambda x: float(x) if x not in (None, "", "null") else None
    for a in r.json().get("data", []):
        if not a.get("cusip") or not re.search(r"Note|Bond", a.get("security_type", "Note"), re.I) and a.get("security_type"):
            continue
        btc, hy, ind, tot = f(a.get("bid_to_cover_ratio")), f(a.get("high_yield")), f(a.get("indirect_bidder_accepted")), f(a.get("total_accepted"))
        ipct = round(ind / tot * 100, 1) if ind is not None and tot else None
        if btc is None:
            rating, interp = "UPCOMING / NO RESULT YET", "Scheduled supply. Check bid-to-cover and indirect demand when the result is released."
        elif btc >= 2.55:
            rating, interp = "STRONG DEMAND", f"Bid-to-cover of {btc}x shows firm appetite, which supports bond prices and limits yield spikes."
        elif btc < 2.30:
            rating, interp = "WEAK DEMAND", f"Low bid-to-cover ({btc}x). Weaker demand can push bond prices down and yields up; USD support depends on why yields rose."
        else:
            rating, interp = "IN LINE", f"Bid-to-cover of {btc}x is close to typical levels."
        cur.execute("INSERT OR REPLACE INTO treasury_auctions VALUES (?,?,?,?,?,?,?,?,?,?)", (a["cusip"], a.get("issue_date", ""), a.get("record_date", ""), a.get("security_term", ""), f(a.get("offering_amt")), btc, hy, ipct, rating, interp))
        n += 1
    conn.commit(); conn.close()
    return n

def clean_num(val) -> Optional[float]:
    m = re.match(r"^\s*[<>]?\s*(-?[\d.,]+)\s*([%KMBT]?)", str(val or ""))
    if not m:
        return None
    try:
        return float(m[1].replace(",", "")) * {"K": 1e3, "M": 1e6, "B": 1e9, "T": 1e12}.get(m[2], 1)
    except ValueError:
        return None

SCORED = re.compile(r"cpi|inflation|pce|ppi|gdp|pmi|retail sales|employment|unemployment|jobless|claimant|payroll|nfp|earnings|wage|confidence|sentiment|industrial production|manufacturing", re.I)
SKIP = re.compile(r"speaks|speech|minutes|meeting|auction|holiday|decision|statement", re.I)
INVERSE = re.compile(r"unemployment|jobless|claimant|claims", re.I)

def surprise_for(title: str, actual: str, forecast: str) -> Optional[float]:
    """Direction-adjusted surprise in % of forecast (positive = supportive for the currency). None when not scorable."""
    a, f = clean_num(actual), clean_num(forecast)
    if a is None or f is None or f == 0 or SKIP.search(title) or not SCORED.search(title):
        return None
    s = (a - f) / abs(f) * 100 * (-1 if INVERSE.search(title) else 1)
    return round(max(-10.0, min(10.0, s)), 2)

def interpret(ccy, title, actual, forecast, previous, s) -> str:
    if not actual:
        return f"Upcoming {ccy} release. Consensus {forecast or 'N/A'}, previous {previous or 'N/A'}."
    if s is None:
        return f"{title} released at {actual} (forecast {forecast or 'N/A'}). Not scored: no scoring rule or no forecast."
    tilt = "supportive" if s > 0 else "negative" if s < 0 else "neutral"
    extra = " Hotter inflation is read as hawkish; growth concerns can reverse this." if re.search(r"cpi|inflation|pce|ppi", title, re.I) else ""
    return f"{title} printed {actual} against a forecast of {forecast}. First reading is {tilt} for {ccy} ({s:+.1f}% surprise).{extra}"

def save_events(rows: List[Dict[str, str]], source: str) -> int:
    conn = db(); cur = conn.cursor(); n = 0
    for e in rows:
        s = surprise_for(e["title"], e["act"], e["fore"])
        cur.execute("INSERT OR REPLACE INTO economic_events VALUES (?,?,?,?,?,?,?,?,?,?,?)", (e["id"], e["ts"], e["ccy"], e["title"], e["impact"], e["prev"], e["fore"], e["act"], s, interpret(e["ccy"], e["title"], e["act"], e["fore"], e["prev"], s), source))
        n += 1
    conn.commit(); conn.close()
    return n

@feed("calendar", "Economic calendar (biquote, Forex Factory fallback)", "Economic calendar", 120)
async def f_calendar(c):
    rows, note, ccys = [], "", {"US": "USD", "GB": "GBP", "EU": "EUR", "AU": "AUD", "NZ": "NZD"}
    def show(v, x):
        if v is None:
            return ""
        suf = "%" if "percent" in str(x.get("unit") or "").lower() else {"thousands": "K", "millions": "M", "billions": "B", "trillions": "T"}.get(str(x.get("multiplier") or "").lower(), "")
        return f"{v}{suf}"
    try:
        d = date.today()
        r = await c.get("https://biquote.io/api/calendar", params={"from": str(d - timedelta(days=21)), "to": str(d + timedelta(days=14)), "countries": ",".join(ccys)}, timeout=25)
        r.raise_for_status()
        for x in r.json():
            if x.get("countryCode") in ccys and x.get("type") != "holiday":
                rows.append(dict(id=f"bq_{x['eventId']}_{x['time'][:10]}", ts=x["time"], ccy=ccys[x["countryCode"]], title=x["name"], impact={"low": "Low", "medium": "Medium", "high": "High"}.get(x.get("importance"), "Low"),
                                 prev=show(x.get("previous"), x), fore=show(x.get("forecast"), x), act=show(x.get("actual"), x)))
        if rows:
            return save_events(rows, "biquote"), ""
        note = "biquote returned no events; "
    except Exception as e:
        note = f"biquote failed ({safe_err(e)}); "
    for url in ("https://nfs.faireconomy.media/ff_calendar_lastweek.json", "https://nfs.faireconomy.media/ff_calendar_thisweek.json"):
        try:
            r = await c.get(url, timeout=20); r.raise_for_status()
            for ev in r.json():
                ccy = (ev.get("country") or "").strip().upper()
                if ccy in CURRENCIES:
                    t = (ev.get("title") or "").strip(); ds = (ev.get("date") or "").strip()
                    rows.append(dict(id=f"ff_{ccy}_{ds}_{t[:30]}", ts=ds, ccy=ccy, title=t, impact=ev.get("impact", "Low"), prev=(ev.get("previous") or "").strip(), fore=(ev.get("forecast") or "").strip(), act=(ev.get("actual") or "").strip()))
        except Exception as e:
            note += f"{url.rsplit('/', 1)[-1]}: {safe_err(e)}; "
    return (save_events(rows, "ff") if rows else 0), note + ("FALLBACK: forecast/previous only, no actuals" if rows else "")

def parse_feed(xml_text: str, source: str) -> List[tuple]:
    root, out = ET.fromstring(xml_text), []
    for el in root.iter():
        if el.tag.split("}")[-1] not in ("item", "entry"):
            continue
        get = lambda n: next((x for x in el if x.tag.split("}")[-1] == n), None)
        t, l = get("title"), get("link")
        link = (l.get("href") if l is not None and l.get("href") else (l.text if l is not None else "")) or ""
        pub = next((get(n).text for n in ("pubDate", "updated", "published") if get(n) is not None and get(n).text), "")
        if t is not None and t.text and link.startswith("http"):
            try:
                from email.utils import parsedate_to_datetime
                p = iso(parsedate_to_datetime(pub).astimezone(timezone.utc))
            except Exception:
                p = iso(parse_ts(pub)) if parse_ts(pub) else ""
            out.append((link.strip(), source, re.sub(r"\s+", " ", t.text).strip()[:240], p))
    return out[:8]

@feed("news", "Central-bank and financial headlines (RSS)", "News", 60)
async def f_news(c):
    failed, items = [], []
    async def one(name, url):
        try:
            r = await c.get(url, timeout=15); r.raise_for_status()
            items.extend(parse_feed(r.text, name))
        except Exception:
            failed.append(name)
    await asyncio.gather(*(one(n, u) for n, u in RSS))
    if items:
        conn = db(); now = iso()
        conn.executemany("INSERT OR IGNORE INTO news_items VALUES (?,?,?,?,?)", [(u, s, t, p, now) for u, s, t, p in items])
        conn.commit(); conn.close()
    return len(items), (f"failed: {', '.join(failed)}" if failed else "")

@feed("cot", "CFTC Commitments of Traders: currency futures", "Futures positioning", 3600)
async def f_cot(c):
    n, failed, conn = 0, [], db()
    async def one(ccy, pat):
        try:
            r = await c.get("https://publicreporting.cftc.gov/resource/6dca-aqww.json", params={"$where": f"market_and_exchange_names like '{pat}'", "$order": "report_date_as_yyyy_mm_dd DESC", "$limit": 3}, timeout=25)
            r.raise_for_status()
            return ccy, r.json()
        except Exception:
            failed.append(ccy)
            return ccy, []
    for ccy, rows in await asyncio.gather(*(one(k, v) for k, v in COT.items())):
        for x in rows:
            try:
                lo, sh = float(x["noncomm_positions_long_all"]), float(x["noncomm_positions_short_all"])
                conn.execute("INSERT OR REPLACE INTO cot_positions VALUES (?,?,?,?,?,?)", (x["report_date_as_yyyy_mm_dd"][:10], ccy, lo, sh, lo - sh, float(x["open_interest_all"])))
                n += 1
            except (KeyError, ValueError):
                pass
    conn.commit(); conn.close()
    return n, (f"no data for: {', '.join(failed)}" if failed else "")

# ============================ 4. REFRESH ORCHESTRATION ============================
REFRESH_LOCK = asyncio.Lock()
LAST_REFRESH: Dict[str, Any] = {}

async def run_feed(name: str, client: httpx.AsyncClient) -> Dict[str, Any]:
    meta, t0, now = FEEDS[name], time.time(), iso()
    conn = db(); old = conn.execute("SELECT * FROM feed_status WHERE name=?", (name,)).fetchone(); conn.close()
    last_ok = old["last_success"] if old else None
    lo = parse_ts(last_ok)
    if lo and (datetime.now(timezone.utc) - lo).total_seconds() < meta["cooldown"]:
        age = int((datetime.now(timezone.utc) - lo).total_seconds())
        return dict(name=name, label=meta["label"], state="SKIPPED", rows=0, message=f"Refreshed {age}s ago (cooldown {meta['cooldown']}s); existing data is current", duration_ms=0, last_success=last_ok, kept_previous=True)
    state, rows, msg = "OK", 0, ""
    try:
        res = await asyncio.wait_for(meta["fn"](client), timeout=60)
        rows, msg = res if isinstance(res, tuple) else (res, "")
        state = "EMPTY" if rows == 0 else ("PARTIAL" if msg else "OK")
        if state == "EMPTY":
            msg = msg or "Provider returned no valid rows; previous data kept"
    except Exception as e:
        state, msg = "FAILED", safe_err(e) or "timeout"
    ok = state in ("OK", "PARTIAL")
    conn = db()
    conn.execute("INSERT OR REPLACE INTO feed_status VALUES (?,?,?,?,?,?,?)", (name, state, rows, msg, now, now if ok else last_ok, int((time.time() - t0) * 1000)))
    conn.commit(); conn.close()
    return dict(name=name, label=meta["label"], state=state, rows=rows, message=msg, duration_ms=int((time.time() - t0) * 1000), last_success=now if ok else last_ok, kept_previous=not ok)

async def refresh_all(names: Optional[List[str]], trigger: str) -> Optional[Dict[str, Any]]:
    """Runs feeds, then scoring. Returns None if a refresh is already running."""
    if REFRESH_LOCK.locked():
        return None
    async with REFRESH_LOCK:
        started = iso()
        async with httpx.AsyncClient(headers={"User-Agent": UA}, follow_redirects=True) as client:
            results = await asyncio.gather(*(run_feed(n, client) for n in (names or list(FEEDS))))
        scored = True
        try:
            run_scoring_engine()
        except Exception as e:
            scored = f"scoring failed: {safe_err(e)}"
        tally = {s: sum(1 for r in results if r["state"] == s) for s in ("OK", "PARTIAL", "EMPTY", "FAILED", "SKIPPED")}
        LAST_REFRESH.clear()
        LAST_REFRESH.update(trigger=trigger, started=started, finished=iso(), results=results, tally=tally, scoring=scored)
        return dict(LAST_REFRESH)

# ============================ 5. SCORING ============================
def clip(x, lo=0.0, hi=100.0):
    return max(lo, min(hi, x))

def fx_basket(cur) -> Dict[str, Optional[float]]:
    """Relative FX performance. Needs all four USD pairs fresh (<24h); otherwise every value is None."""
    ch, limit = {}, iso(datetime.now(timezone.utc) - timedelta(hours=24))
    for pair, ccy in [("EUR/USD", "EUR"), ("GBP/USD", "GBP"), ("AUD/USD", "AUD"), ("NZD/USD", "NZD")]:
        r = cur.execute("SELECT pct_change FROM market_snapshots WHERE symbol=? AND timestamp>=? AND pct_change IS NOT NULL ORDER BY id DESC LIMIT 1", (pair, limit)).fetchone()
        if not r:
            return {c: None for c in CURRENCIES}
        ch[ccy] = r[0]
    ch["USD"] = -sum(ch.values()) / 4.0
    mean = sum(ch.values()) / 5
    return {c: round(clip(50 + (ch[c] - mean) * 25), 1) for c in CURRENCIES}

def run_scoring_engine():
    conn = db(); cur = conn.cursor(); now = datetime.now(timezone.utc)
    fx = fx_basket(cur)
    rates = [CENTRAL_BANKS[c]["rate"] for c in CURRENCIES]; avg_rate = sum(rates) / len(rates)
    bond_sym = {"USD": "US10Y", "GBP": "GB10Y", "EUR": "DE10Y", "AUD": "AU10Y", "NZD": "NZ10Y"}
    for ccy in CURRENCIES:
        rows = cur.execute("SELECT timestamp, impact, surprise_score FROM economic_events WHERE currency=? AND actual!='' AND surprise_score IS NOT NULL", (ccy,)).fetchall()
        wsum = tot = 0.0
        for r in rows:
            t = parse_ts(r["timestamp"])
            if not t:
                continue
            w = {"High": 3, "Medium": 2}.get(r["impact"], 1) * 0.5 ** (max((now - t).total_seconds() / 86400, 0) / 14)
            wsum += w; tot += w * r["surprise_score"]
        econ = round(clip(50 + tot / wsum * 5), 1) if wsum else None
        policy = round(clip(50 + (CENTRAL_BANKS[ccy]["rate"] - avg_rate) * 14), 1)
        b = cur.execute("SELECT value, pct_change FROM market_snapshots WHERE symbol=? ORDER BY id DESC LIMIT 1", (bond_sym[ccy],)).fetchone()
        bond = round(clip(45 + b["value"] * 2.2 + (b["pct_change"] or 0) * 0.25), 1) if b else None
        parts = [(econ, .40), (policy, .35), (bond, .25)]
        avail = [(v, w) for v, w in parts if v is not None]
        comp = round(sum(v * w for v, w in avail) / sum(w for _, w in avail), 1) if len(avail) >= 2 else None
        gap = None if comp is None or fx[ccy] is None else comp - fx[ccy]
        conf = "INSUFFICIENT DATA" if gap is None else "CONFIRMED TREND (Macro & Price Aligned)" if abs(gap) <= 10 else "BULLISH DIVERGENCE (Strong Macro, Lagging Price)" if gap > 0 else "BEARISH DIVERGENCE (Weak Macro, Overextended Price)"
        cur.execute("INSERT INTO currency_scores (timestamp,currency,economic_strength,monetary_policy_strength,bond_market_strength,macro_composite,fx_basket_strength,market_confirmation) VALUES (?,?,?,?,?,?,?,?)", (iso(now), ccy, econ, policy, bond, comp, fx[ccy], conf))
    conn.commit(); conn.close()

PAIRS = [("EUR", "USD"), ("GBP", "USD"), ("AUD", "USD"), ("NZD", "USD"), ("EUR", "GBP"), ("EUR", "AUD"), ("EUR", "NZD"), ("GBP", "AUD"), ("GBP", "NZD"), ("AUD", "NZD")]
PILLARS = [("economic_strength", "economic data"), ("monetary_policy_strength", "policy rate"), ("bond_market_strength", "bond yields")]

def build_pairs(scores: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    by = {s["currency"]: s for s in scores}; out = []
    for b, q in PAIRS:
        sb, sq = by.get(b), by.get(q)
        row = dict(pair=f"{b}/{q}", bias="INSUFFICIENT DATA", spread=None, confirmation="N/A", confidence="N/A", reasoning="One or both currencies lack enough inputs for a macro score.", invalidation="N/A")
        if sb and sq and sb["macro_composite"] is not None and sq["macro_composite"] is not None:
            spread = round(sb["macro_composite"] - sq["macro_composite"], 1)
            diffs = [(name, sb[k] - sq[k]) for k, name in PILLARS if sb[k] is not None and sq[k] is not None]
            diffs.sort(key=lambda d: -abs(d[1]))
            lead = [f"{name} ({'+' if d > 0 else ''}{d:.1f} for {b})" for name, d in diffs[:2]]
            bias = "BULLISH" if spread >= 10 else "BEARISH" if spread <= -10 else "NEUTRAL"
            fxd = None if sb["fx_basket_strength"] is None or sq["fx_basket_strength"] is None else sb["fx_basket_strength"] - sq["fx_basket_strength"]
            conf = "NO PRICE DATA" if fxd is None else "NEUTRAL" if bias == "NEUTRAL" else "CONFIRMED" if (spread > 0) == (fxd > 0) and abs(fxd) >= 4 else "NOT CONFIRMED" if (spread > 0) != (fxd > 0) else "WEAK"
            n_ok = len(diffs)
            confidence = "HIGH" if conf == "CONFIRMED" and abs(spread) >= 20 and n_ok == 3 else "MEDIUM" if conf in ("CONFIRMED", "WEAK") and n_ok >= 2 else "LOW"
            strong, weak = (b, q) if spread > 0 else (q, b)
            row.update(bias=bias, spread=spread, confirmation=conf, confidence=confidence,
                       reasoning=(f"{b} macro score {sb['macro_composite']} vs {q} {sq['macro_composite']}. Biggest gaps: {', '.join(lead) or 'n/a'}. Based on {n_ok} of 3 pillars." if bias != "NEUTRAL" else f"Macro scores are close ({sb['macro_composite']} vs {q} {sq['macro_composite']}); no clear fundamental edge."),
                       invalidation=(f"Bias is invalid if the {b}/{q} macro spread moves inside +/-5, if price action keeps moving against the bias (confirmation stays NOT CONFIRMED), or if a high-impact {strong} release misses forecast or a {weak} release beats it." if bias != "NEUTRAL" else "A spread beyond +/-10 would create a bias."))
        out.append(row)
    return out

# ============================ 6. API ============================
async def scheduled(names, trigger):
    await refresh_all(names, trigger)

@app.on_event("startup")
async def startup_event():
    init_db()
    asyncio.create_task(refresh_all(None, "startup"))
    sched = AsyncIOScheduler()
    jobs = [(["twelvedata", "yahoo", "calendar"], 10), (["fred", "treasury"], 30), (["news"], 15), (["cot"], 360)]
    for names, mins in jobs:
        sched.add_job(scheduled, "interval", minutes=mins, args=[names, "scheduled"], max_instances=1, coalesce=True)
    sched.start()

@app.get("/")
def serve_frontend():
    # Always serve the index.html that sits next to this main.py (not the shell's current folder), and never cache it
    return FileResponse(os.path.join(os.path.dirname(os.path.abspath(__file__)), "index.html"),
                        headers={"Cache-Control": "no-store"})

@app.post("/api/refresh")
async def manual_refresh():
    res = await refresh_all(None, "manual")
    if res is None:
        return JSONResponse({"status": "busy", "message": "A refresh is already running. Wait for it to finish."}, status_code=409)
    return {"status": "completed", **res}

STALE = {"LIVE": 1800, "DELAYED": 3600 * 3, "LAST CLOSE": 5 * 86400, "MONTHLY": 45 * 86400}

@app.get("/api/dashboard")
def get_full_dashboard() -> Dict[str, Any]:
    conn = db(); cur = conn.cursor(); now = datetime.now(timezone.utc)
    scores = []
    for ccy in CURRENCIES:
        r = cur.execute("SELECT * FROM currency_scores WHERE currency=? ORDER BY id DESC LIMIT 1", (ccy,)).fetchone()
        old = cur.execute("SELECT macro_composite FROM currency_scores WHERE currency=? AND timestamp<=? AND macro_composite IS NOT NULL ORDER BY id DESC LIMIT 1", (ccy, iso(now - timedelta(hours=24)))).fetchone()
        if r:
            d = dict(r)
            d["change_24h"] = round(d["macro_composite"] - old[0], 1) if old and d["macro_composite"] is not None else None
            d["central_bank"] = CENTRAL_BANKS[ccy]
            scores.append(d)
    scores.sort(key=lambda x: (x["macro_composite"] is None, -(x["macro_composite"] or 0)))
    kpis: Dict[str, Any] = {}
    for sym in set(list(FRED_SERIES) + TD_PAIRS + list(YAHOO)):
        r = cur.execute("SELECT * FROM market_snapshots WHERE symbol=? ORDER BY id DESC LIMIT 1", (sym,)).fetchone()
        if r:
            kpis[sym] = dict(r)
    for target, key in FALLBACKS.items():
        old_t = parse_ts(kpis[target]["timestamp"]) if target in kpis else None
        if (target not in kpis or (old_t and (now - old_t).total_seconds() > 6 * 3600)) and key in kpis:
            kpis[target] = {**kpis[key], "fallback": True}
    for k in kpis.values():
        t = parse_ts(k.get("timestamp")); k["age_seconds"] = int((now - t).total_seconds()) if t else None
        k["mode"] = k.get("mode") or "LAST CLOSE"; k["stale"] = bool(k["age_seconds"] is not None and k["age_seconds"] > STALE.get(k["mode"], 86400))
    src = "biquote" if cur.execute("SELECT 1 FROM economic_events WHERE source='biquote' AND timestamp>=? LIMIT 1", (iso(now - timedelta(days=5)),)).fetchone() else "ff"
    events = []
    for ccy in CURRENCIES:
        events += [dict(x) for x in cur.execute("SELECT * FROM economic_events WHERE currency=? AND (source=? OR source IS NULL OR ?='ff') ORDER BY timestamp DESC LIMIT 15", (ccy, src, src)).fetchall()]
    events.sort(key=lambda x: x.get("timestamp") or "", reverse=True)
    auctions = [dict(x) for x in cur.execute("SELECT * FROM treasury_auctions ORDER BY record_date DESC LIMIT 10")]
    news = [dict(x) for x in cur.execute("SELECT source,title,url,published FROM news_items ORDER BY COALESCE(NULLIF(published,''), fetched_at) DESC LIMIT 30")]
    cot = []
    for ccy in COT:
        rows = cur.execute("SELECT * FROM cot_positions WHERE ccy=? ORDER BY report_date DESC LIMIT 2", (ccy,)).fetchall()
        if rows:
            cot.append(dict(ccy=ccy, report_date=rows[0]["report_date"], net=rows[0]["net"], net_change=(rows[0]["net"] - rows[1]["net"]) if len(rows) > 1 else None, net_pct_oi=round(rows[0]["net"] / rows[0]["open_interest"] * 100, 1) if rows[0]["open_interest"] else None))
    status = {r["name"]: dict(r) for r in cur.execute("SELECT * FROM feed_status")}
    feeds = [dict(name=n, label=m["label"], category=m["category"], **{k: status.get(n, {}).get(k) for k in ("state", "rows", "message", "last_attempt", "last_success", "duration_ms")}) for n, m in FEEDS.items()]
    history = [dict(x) for x in cur.execute("SELECT timestamp,currency,macro_composite,fx_basket_strength FROM currency_scores ORDER BY id DESC LIMIT 60")]
    conn.close()
    return {"last_updated": iso(now), "refresh_running": REFRESH_LOCK.locked(), "last_refresh": LAST_REFRESH or None, "feeds": feeds,
            "keys_configured": {"fred": bool(FRED_API_KEY), "twelvedata": bool(TWELVE_DATA_API_KEY)}, "currency_leaderboard": scores, "pair_intelligence": build_pairs(scores),
            "central_banks": CENTRAL_BANKS, "kpis": kpis, "score_history": history, "economic_calendar": events, "calendar_source": src, "treasury_auctions": auctions, "news": news, "cot": cot}
