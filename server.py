from __future__ import annotations

import base64
import bisect
import csv
import json
import os
import time
import urllib.request
import urllib.error
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from http.server import HTTPServer, SimpleHTTPRequestHandler
from pathlib import Path
from typing import Dict, List, Optional
from urllib.parse import urlparse

BASE_DIR = Path(__file__).resolve().parent
DATA_FILE = BASE_DIR / "trades.csv"
INSTRUMENTS_FILE = BASE_DIR / "instruments.json"

UA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko)"

# Optional HTTP Basic Auth. Set APP_PASSWORD in the deploy env to lock the whole site
# (read + write). Leave it unset for local development = no auth.
APP_USER = os.environ.get("APP_USER", "family")
APP_PASSWORD = os.environ.get("APP_PASSWORD", "")

# How long to trust cached data before refetching.
PRICE_TTL = 600        # 10 min — live quotes
FX_TTL = 6 * 3600      # 6 h   — ECB publishes once a working day

# ----- tiny in-memory caches: key -> (timestamp, value) -----
_price_cache: Dict[str, tuple] = {}
_fx_cache: Dict[str, tuple] = {}


def _safe_float(value) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return 0.0


def _http_json(url: str, timeout: int = 8) -> Optional[dict]:
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.loads(r.read().decode("utf-8"))
    except (urllib.error.URLError, urllib.error.HTTPError, ValueError, TimeoutError, OSError):
        return None


# ============================ TRADES ============================
def load_trades() -> List[Dict]:
    trades: List[Dict] = []
    if not DATA_FILE.exists():
        return trades
    with DATA_FILE.open(newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            trades.append({
                "id": row.get("#") or "",
                "date": row.get("Date", ""),
                "symbol": (row.get("Symbol") or "").upper(),
                "asset": row.get("Asset", ""),
                "action": row.get("Action", ""),
                "quantity": _safe_float(row.get("Quantity")),
                "priceEur": _safe_float(row.get("Price (€)") or row.get("Price (EUR)")),
                "totalEur": _safe_float(row.get("Total (€)") or row.get("Total (EUR)")),
                "buyer": row.get("Buyer", ""),
            })
    return trades



# ============================ INSTRUMENTS ============================
def load_instruments() -> Dict[str, Dict]:
    if not INSTRUMENTS_FILE.exists():
        return {}
    try:
        raw = json.loads(INSTRUMENTS_FILE.read_text(encoding="utf-8"))
    except (ValueError, OSError):
        return {}
    return {k.upper(): v for k, v in raw.items() if not k.startswith("_")}


_isin_cache: Dict[str, tuple] = {}
ISIN_TTL = 30 * 24 * 3600  # an ISIN->symbol mapping basically never changes


def yahoo_search_isin(isin: str) -> Optional[str]:
    """Resolve an ISIN to a Yahoo symbol (cached ~forever). Prefers a Xetra/EUR listing."""
    isin = (isin or "").upper().strip()
    if not isin:
        return None
    now = time.time()
    cached = _isin_cache.get(isin)
    if cached and now - cached[0] < ISIN_TTL:
        return cached[1]
    data = _http_json(f"https://query1.finance.yahoo.com/v1/finance/search?q={isin}&quotesCount=10&newsCount=0")
    quotes = (data or {}).get("quotes") or []
    syms = [q.get("symbol") for q in quotes if q.get("symbol")]
    if not syms:
        return cached[1] if cached else None
    # prefer Xetra (.DE), then Frankfurt (.F), then London (.L), else first result
    best = next((s for s in syms if s.endswith(".DE")), None) \
        or next((s for s in syms if s.endswith(".F")), None) \
        or next((s for s in syms if s.endswith(".L")), None) \
        or syms[0]
    _isin_cache[isin] = (now, best)
    return best


def resolve_symbol(symbol: str, instruments: Dict[str, Dict]) -> Dict:
    """Map a Trade Republic ticker -> the symbol a price API understands.
    Priority: explicit 'yahoo' override > ISIN lookup > the raw ticker."""
    sym = (symbol or "").upper()
    meta = instruments.get(sym)
    if meta:
        yahoo = meta.get("yahoo")
        source = "manual"
        if not yahoo and meta.get("isin"):
            yahoo = yahoo_search_isin(meta["isin"])
            source = "isin" if yahoo else "fallback"
        if not yahoo:
            yahoo, source = sym, "fallback"
        return {"input": sym, "yahoo": yahoo, "name": meta.get("name", sym),
                "class": meta.get("class", "Stock"), "isin": meta.get("isin", ""),
                "verify": bool(meta.get("verify")), "mapped": True, "source": source}
    # Unknown ticker: try it verbatim and flag it so the UI can warn.
    return {"input": sym, "yahoo": sym, "name": sym, "class": "Stock", "isin": "",
            "verify": False, "mapped": False, "source": "fallback"}


# ============================ CURRENCY (ECB via Frankfurter) ============================
def fx_to_eur_rates() -> Dict[str, float]:
    """Returns {currency: units_per_1_EUR}. So price_eur = price_native / rates[ccy]."""
    now = time.time()
    cached = _fx_cache.get("rates")
    if cached and now - cached[0] < FX_TTL:
        return cached[1]
    data = _http_json("https://api.frankfurter.app/latest?from=EUR")
    rates = {"EUR": 1.0}
    if data and isinstance(data.get("rates"), dict):
        rates.update({k.upper(): float(v) for k, v in data["rates"].items()})
        _fx_cache["rates"] = (now, rates)
    elif cached:
        return cached[1]  # serve stale on failure
    return rates


# Yahoo quotes some venues in a currency's *minor* unit (e.g. LSE in pence "GBp",
# JSE in cents "ZAc", TASE in agorot "ILA"). Normalise to the major ISO unit first.
_MINOR_UNITS = {"GBP": ("GBP", 100), "GBX": ("GBP", 100), "ZAC": ("ZAR", 100), "ILA": ("ILS", 100)}


def to_eur(price: float, currency: str, rates: Dict[str, float]) -> Optional[float]:
    raw = currency or "EUR"
    # 'GBp' (lowercase p) means pence; 'GBP' means pounds — only the exact-case minor forms divide.
    if raw in ("GBp", "GBX", "ZAc", "ILA"):
        iso, factor = _MINOR_UNITS[raw.upper()]
        price = price / factor
        currency = iso
    else:
        currency = raw.upper()
    if currency == "EUR":
        return price
    rate = rates.get(currency)
    return price / rate if rate else None


# ============================ QUOTES (Yahoo chart endpoint, no auth) ============================
def yahoo_quote(yahoo_symbol: str) -> Optional[Dict]:
    now = time.time()
    cached = _price_cache.get(yahoo_symbol)
    if cached and now - cached[0] < PRICE_TTL:
        return cached[1]
    url = f"https://query1.finance.yahoo.com/v8/finance/chart/{yahoo_symbol}?interval=1d&range=1d"
    data = _http_json(url)
    try:
        meta = data["chart"]["result"][0]["meta"]
        q = {"price": float(meta["regularMarketPrice"]), "currency": meta.get("currency", "USD"),
             "exchange": meta.get("exchangeName", ""), "asOf": int(meta.get("regularMarketTime", now)),
             "quoteName": meta.get("longName") or meta.get("shortName") or ""}
        _price_cache[yahoo_symbol] = (now, q)
        return q
    except (TypeError, KeyError, IndexError, ValueError):
        return cached[1] if cached else None


def price_in_eur(symbol: str, instruments: Dict[str, Dict], rates: Dict[str, float]) -> Dict:
    r = resolve_symbol(symbol, instruments)
    out = {"symbol": r["input"], "yahoo": r["yahoo"], "name": r["name"], "class": r["class"],
           "isin": r["isin"], "source": r["source"], "mapped": r["mapped"], "verify": r["verify"],
           "quoteName": "", "priceEur": None, "native": None, "currency": None, "status": "ok"}
    q = yahoo_quote(r["yahoo"])
    if not q:
        out["status"] = "no_quote"
        return out
    eur = to_eur(q["price"], q["currency"], rates)
    out.update({"native": round(q["price"], 4), "currency": q["currency"], "quoteName": q.get("quoteName", ""),
                "priceEur": round(eur, 4) if eur is not None else None,
                "exchange": q["exchange"], "asOf": q["asOf"]})
    if eur is None:
        out["status"] = "no_fx"
    return out


def prices_for(symbols: List[str]) -> Dict:
    instruments = load_instruments()
    rates = fx_to_eur_rates()
    symbols = sorted({(s or "").upper() for s in symbols if s})
    results: Dict[str, Dict] = {}
    with ThreadPoolExecutor(max_workers=8) as ex:
        for res in ex.map(lambda s: price_in_eur(s, instruments, rates), symbols):
            results[res["symbol"]] = res
    return {"asOf": int(time.time()), "base": "EUR", "fxAsOf": _fx_cache.get("rates", (0,))[0], "prices": results}


# ============================ HISTORY (return over time vs S&P) ============================
_hist_cache: Dict[str, tuple] = {}
HIST_TTL = 3 * 3600
BENCHMARK_SYMBOL = "SXR8.DE"   # iShares Core S&P 500 (EUR) — same fund the family holds as CSPX/SXR8
MEMBERS = ["Pauls", "Zile", "Vidvuds", "Liga"]


def yahoo_history(yahoo_symbol: str, p1: int, p2: int) -> Optional[Dict]:
    """Daily closes for a symbol over [p1,p2] (unix secs). Returns {prices:{date:close}, currency}."""
    ck = f"{yahoo_symbol}:{p1//86400}:{p2//86400}"
    now = time.time()
    cached = _hist_cache.get(ck)
    if cached and now - cached[0] < HIST_TTL:
        return cached[1]
    url = (f"https://query1.finance.yahoo.com/v8/finance/chart/{yahoo_symbol}"
           f"?period1={p1}&period2={p2}&interval=1d")
    data = _http_json(url, timeout=12)
    try:
        res = data["chart"]["result"][0]
        ts = res["timestamp"]
        closes = res["indicators"]["quote"][0]["close"]
        ccy = res["meta"].get("currency", "USD")
        prices = {}
        for t, c in zip(ts, closes):
            if c is None:
                continue
            d = datetime.fromtimestamp(t, tz=timezone.utc).strftime("%Y-%m-%d")
            prices[d] = float(c)
        out = {"prices": prices, "currency": ccy}
        _hist_cache[ck] = (now, out)
        return out
    except (TypeError, KeyError, IndexError, ValueError):
        return cached[1] if cached else None


def fx_history(currencies, start: str, end: str) -> Dict[str, Dict[str, float]]:
    """{ccy: {date: units_per_1_EUR}} for the date range (ECB business days)."""
    ccys = sorted({c.upper() for c in currencies if c and c.upper() != "EUR"})
    if not ccys:
        return {}
    data = _http_json(f"https://api.frankfurter.app/{start}..{end}?from=EUR&to={','.join(ccys)}")
    out: Dict[str, Dict[str, float]] = {c: {} for c in ccys}
    for d, m in ((data or {}).get("rates") or {}).items():
        for c, v in m.items():
            out.setdefault(c, {})[d] = float(v)
    return out


def _ffill(series_map: Dict[str, float], axis: List[str]) -> Dict[str, Optional[float]]:
    """Align a {date:val} map onto sorted `axis`, carrying the last known value forward."""
    keys = sorted(series_map)
    out: Dict[str, Optional[float]] = {}
    i, last = 0, None
    for d in axis:
        while i < len(keys) and keys[i] <= d:
            last = series_map[keys[i]]
            i += 1
        out[d] = last
    return out


def _at_or_before(keys: List[str], smap: Dict[str, float], date: str) -> Optional[float]:
    i = bisect.bisect_right(keys, date) - 1
    return smap[keys[i]] if i >= 0 else (smap[keys[0]] if keys else None)


def _hist_eur(close, ccy, date, fx_ff) -> Optional[float]:
    if close is None:
        return None
    if ccy in ("GBp", "GBX", "ZAc", "ILA"):
        iso, factor = _MINOR_UNITS[ccy.upper()]
        close = close / factor
        ccy = iso
    else:
        ccy = (ccy or "EUR").upper()
    if ccy == "EUR":
        return close
    rates = fx_ff.get(ccy)
    r = rates.get(date) if rates else None
    return close / r if r else None


def build_history(max_points: int = 160) -> Dict:
    now = time.time()
    trades = [t for t in load_trades() if t.get("date")]
    if not trades:
        return {"series": [], "asOf": int(now)}
    ck = f"{len(trades)}:{max(t['date'] for t in trades)}"
    cached = _hist_cache.get("__build__")
    if cached and cached[1] == ck and now - cached[0] < HIST_TTL:
        return cached[2]

    start = min(t["date"] for t in trades)
    today = datetime.now(tz=timezone.utc).strftime("%Y-%m-%d")
    p1 = int(datetime.strptime(start, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp()) - 86400
    p2 = int(now) + 86400

    sp = yahoo_history(BENCHMARK_SYMBOL, p1, p2)
    if not sp or not sp["prices"]:
        return {"series": [], "asOf": int(now), "error": "no benchmark data"}

    # date axis = S&P trading days, strided down to ~max_points
    axis = sorted(sp["prices"].keys())
    if len(axis) > max_points:
        step = len(axis) / max_points
        idx = sorted({int(i * step) for i in range(max_points)} | {len(axis) - 1})
        axis = [axis[i] for i in idx]

    instruments = load_instruments()
    resolved = {t["symbol"]: resolve_symbol(t["symbol"], instruments) for t in trades}

    # fetch each holding's history in parallel
    def fetch(sym):
        return sym, yahoo_history(resolved[sym]["yahoo"], p1, p2)
    histories = {}
    with ThreadPoolExecutor(max_workers=8) as ex:
        for sym, h in ex.map(fetch, resolved.keys()):
            if h and h["prices"]:
                histories[sym] = h

    currencies = {h["currency"] for h in histories.values()} | {sp["currency"]}
    fx_raw = fx_history(currencies, start, today)
    fx_ff = {c: _ffill(m, axis) for c, m in fx_raw.items()}

    # EUR price series per symbol on the axis
    sym_eur = {}
    for sym, h in histories.items():
        pff = _ffill(h["prices"], axis)
        sym_eur[sym] = {d: _hist_eur(pff[d], h["currency"], d, fx_ff) for d in axis}

    sp_keys = sorted(sp["prices"])
    sp_ff = _ffill(sp["prices"], axis)
    sp_eur_ff = {d: _hist_eur(sp_ff[d], sp["currency"], d, fx_ff) for d in axis}

    sgn = lambda t: -1 if "sell" in (t["action"] or "").lower() else 1

    def series_for(sub):
        # each cashflow in this subset "buys" S&P at its trade date (benchmark)
        sp_units_by_date = {}
        for t in sub:
            sp_px = _at_or_before(sp_keys, sp["prices"], t["date"])
            sp_px = _hist_eur(sp_px, sp["currency"], t["date"], fx_ff) if sp_px else None
            u = (sgn(t) * t["totalEur"] / sp_px) if sp_px else 0.0
            sp_units_by_date[t["date"]] = sp_units_by_date.get(t["date"], 0.0) + u
        out = []
        for d in axis:
            invested = sum(sgn(t) * t["totalEur"] for t in sub if t["date"] <= d)
            if invested <= 0:
                continue
            qty = {}
            for t in sub:
                if t["date"] <= d:
                    qty[t["symbol"]] = qty.get(t["symbol"], 0.0) + sgn(t) * t["quantity"]
            value = 0.0
            for sym, q in qty.items():
                px = sym_eur.get(sym, {}).get(d)
                value += q * px if px is not None else 0.0
            sp_units = sum(u for dt, u in sp_units_by_date.items() if dt <= d)
            bench = sp_units * sp_eur_ff[d] if sp_eur_ff[d] else 0.0
            out.append({"date": d, "value": round(value, 2), "invested": round(invested, 2),
                        "benchmark": round(bench, 2)})
        return out

    members = {m: series_for([t for t in trades if t["buyer"] == m]) for m in MEMBERS}
    out = {"series": series_for(trades), "members": members, "asOf": int(now), "benchmark": "S&P 500"}
    _hist_cache["__build__"] = (now, ck, out)
    return out


# ============================ HTTP ============================
class Handler(SimpleHTTPRequestHandler):
    def _auth_ok(self) -> bool:
        if not APP_PASSWORD:
            return True
        h = self.headers.get("Authorization", "")
        if h.startswith("Basic "):
            try:
                user, pw = base64.b64decode(h[6:]).decode("utf-8").split(":", 1)
                return user == APP_USER and pw == APP_PASSWORD
            except Exception:
                return False
        return False

    def _require_auth(self):
        self.send_response(401)
        self.send_header("WWW-Authenticate", 'Basic realm="Family Fund"')
        self.send_header("Content-Length", "0")
        self.end_headers()

    def _json(self, payload, status=200):
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_OPTIONS(self):
        if urlparse(self.path).path in ("/api/trades", "/api/prices"):
            self.send_response(200)
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
            self.send_header("Access-Control-Allow-Headers", "Content-Type")
            self.end_headers()
        else:
            super().do_OPTIONS()

    def do_GET(self):
        if not self._auth_ok():
            return self._require_auth()
        path = urlparse(self.path).path
        if path == "/api/trades":
            return self._json({"trades": load_trades()})
        if path == "/api/instruments":
            return self._json({"instruments": load_instruments()})
        if path == "/api/prices":
            # default: price every symbol currently held
            symbols = sorted({t["symbol"] for t in load_trades() if t["symbol"]})
            return self._json(prices_for(symbols))
        if path == "/api/history":
            return self._json(build_history())
        return super().do_GET()

    def do_POST(self):
        if not self._auth_ok():
            return self._require_auth()
        path = urlparse(self.path).path
        length = int(self.headers.get("Content-Length", 0))
        try:
            data = json.loads(self.rfile.read(length).decode("utf-8")) if length else {}
        except json.JSONDecodeError:
            return self._json({"error": "Invalid JSON"}, 400)

        if path == "/api/prices":
            syms = data.get("symbols") or []
            return self._json(prices_for(syms))

        return self._json({"error": "Not found"}, 404)


def main():
    port = int(os.environ.get("PORT", 8000))
    handler = partial(Handler, directory=str(BASE_DIR))
    with HTTPServer(("", port), handler) as httpd:
        print(f"Serving on http://localhost:{port}")
        httpd.serve_forever()


if __name__ == "__main__":
    main()
