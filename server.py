from flask import Flask, jsonify, request, send_file, Response
import requests, anthropic, threading, time, json, websocket, yfinance as yf, os
from datetime import datetime, timezone, date, timedelta

BASE_DIR = os.path.dirname(os.path.abspath(__file__))

app = Flask(__name__)

TWELVE_KEY   = os.environ.get("TWELVE_KEY",  "819fbedc9ad74d7291f50220934ff879")
FINNHUB_KEY  = os.environ.get("FINNHUB_KEY", "d8jjephr01qh6g3qo72gd8jjephr01qh6g3qo730")
CLAUDE_KEY   = os.environ.get("CLAUDE_KEY",  "YOUR_CLAUDE_KEY_HERE")

# Symbols that need yfinance instead of Twelve Data
# NQ=F / YM=F / Z=F are futures — trade 24/7, match CFD prices on Pepperstone
YF_SYMBOLS = {"^NDX","^IXIC","^DJI","^FTSE","NQ=F","YM=F","Z=F","GC=F"}

# Symbol priority: Twelve Data CFD → futures (yfinance, 24/7) → index (yfinance, exchange hours)
ASSETS = [
    {"key":"gold",    "symbols":["XAU/USD","GC=F"],                        "name":"Gold",       "label":"XAU/USD"},
    {"key":"nasdaq",  "symbols":["NAS100","US100","NQ=F","^NDX","^IXIC"],  "name":"NASDAQ 100", "label":"NQ"},
    {"key":"dow",     "symbols":["US30","YM=F","^DJI"],                    "name":"Dow Jones",  "label":"DOW"},
    {"key":"ftse",    "symbols":["UK100","Z=F","^FTSE"],                   "name":"FTSE 100",   "label":"FTSE"},
    {"key":"bitcoin", "symbols":["BTC/USD"],                               "name":"Bitcoin",    "label":"BTC/USD"},
]
working_symbols = {}   # key -> symbol
working_sources = {}   # key -> "twelve" or "yfinance"

MACRO_SYMBOLS = {
    "DXY":     "DX",
    "S&P 500": "SPX",
    "VIX":     "VIX",
    "10Y":     "TNX",
    "OIL":     "CL1!",
    "EUR/USD": "EUR/USD",
    "GBP/USD": "GBP/USD",
}

DRIVERS = {
    "gold":    ["Dollar Index (DXY) — gold moves inversely to USD strength","Real yields (10Y minus inflation) — negative real yields are bullish gold","VIX / safe-haven demand — fear drives capital into gold","Central bank buying — structural demand from EM central banks","Geopolitical risk — wars, sanctions, macro instability","Oil and inflation expectations — gold as an inflation hedge"],
    "nasdaq":  ["Federal Reserve rate expectations — higher rates hurt growth multiples","Mega-cap tech earnings — Apple, Nvidia, Microsoft drive 40% of index","VIX / risk appetite — NASDAQ sells off hard in risk-off","Dollar strength (DXY) — hurts multinational revenue in USD terms","10Y Treasury yield — competing asset against growth stock valuations","AI and semiconductor cycle — structural tailwind or rotation risk"],
    "dow":     ["US economic growth — GDP, ISM manufacturing, PMI data","Blue-chip corporate earnings — industrial, financial, consumer stocks","Federal Reserve policy — rate path affects all valuations","Trade policy and tariffs — Dow is domestically exposed","Jobs market — NFP and unemployment drive consumer confidence","Consumer spending — retail sales, PCE inflation data"],
    "ftse":    ["GBP/USD — weak sterling makes FTSE exporters more profitable in GBP","Bank of England rate decisions — BoE policy drives gilt yields","UK macro data — CPI, GDP, PMI, retail sales","Mining and energy weighting — Shell, BP, Glencore are ~20% of FTSE","China growth — impacts miners and luxury goods companies","Global risk-off — FTSE 100 is globally exposed, not just the UK"],
    "bitcoin": ["Risk appetite — BTC correlates with NASDAQ in risk-off moves","Regulatory news — SEC, ETF approval/rejection, country-level policy","Institutional demand — ETF inflows from BlackRock, Fidelity etc","Dollar strength — BTC historically inverse to DXY","Macro liquidity — global M2 money supply and Fed balance sheet","On-chain flows — exchange inflows signal distribution / sell pressure"],
}

# ── Price cache ───────────────────────────────────────────────────────────────
price_cache = {}
cache_lock  = threading.Lock()

# ── yfinance fetch (indices) ──────────────────────────────────────────────────
def fetch_yfinance(symbol):
    try:
        t  = yf.Ticker(symbol)
        fi = t.fast_info
        price = getattr(fi, 'last_price', None) or getattr(fi, 'regular_market_price', None)
        if not price or float(price) == 0:
            hist = t.history(period="1d", interval="5m")
            if hist.empty:
                return None
            price = float(hist['Close'].iloc[-1])
        prev  = float(getattr(fi, 'previous_close', None) or price)
        high  = float(getattr(fi, 'day_high',       None) or price)
        low   = float(getattr(fi, 'day_low',        None) or price)
        open_ = float(getattr(fi, 'open',           None) or price)
        # Market hours (UTC)
        now = datetime.now(timezone.utc)
        h, wd = now.hour, now.weekday()  # wd: 0=Mon, 6=Sun
        if symbol in ('NQ=F', 'YM=F', 'GC=F'):
            # Futures trade Sun 23:00 - Fri 22:00 UTC (nearly 24/7)
            is_open = not (wd == 5 or (wd == 6 and h < 23))
        elif symbol == 'Z=F':
            # FTSE futures: Mon-Fri, roughly 01:00-21:00 UTC
            is_open = wd < 5 and 1 <= h < 21
        elif symbol == '^FTSE':
            is_open = wd < 5 and 8 <= h < 17
        else:  # ^NDX, ^DJI, index symbols
            is_open = wd < 5 and 13 <= h < 21
        return {"close": float(price), "previous_close": prev,
                "high": high, "low": low, "open": open_, "is_market_open": is_open}
    except Exception as e:
        print(f"  yfinance {symbol}: {e}")
        return None

# ── Twelve Data fetch (gold, BTC — initial snapshot) ──────────────────────────
def fetch_twelve(symbol):
    r = requests.get("https://api.twelvedata.com/quote",
        params={"symbol": symbol, "apikey": TWELVE_KEY}, timeout=8)
    d = r.json()
    if d.get("status") == "error" or not d.get("close"):
        return None
    return {"close": d.get("close"), "previous_close": d.get("previous_close"),
            "high": d.get("high"), "low": d.get("low"), "open": d.get("open"),
            "is_market_open": d.get("is_market_open", False)}

def build_cache_entry(a, sym, q):
    price = float(q["close"] or 0)
    prev  = float(q["previous_close"] or price)
    high  = float(q["high"] or price)
    low   = float(q["low"] or price)
    open_ = float(q["open"] or price)
    chg   = round(price - prev, 4)
    pct   = round((chg / prev) * 100, 3) if prev else 0
    return {"key": a["key"], "name": a["name"], "label": a["label"],
            "price": round(price, 2), "prev": round(prev, 2),
            "high": round(high, 2), "low": round(low, 2),
            "open": round(open_, 2), "chg": round(chg, 2), "pct": round(pct, 2),
            "market_open": q["is_market_open"], "active_symbol": sym}

def init_prices():
    global working_symbols, working_sources
    for a in ASSETS:
        worked = False
        for sym in a["symbols"]:
            is_yf   = sym in YF_SYMBOLS
            fetcher = fetch_yfinance if is_yf else fetch_twelve
            try:
                q = fetcher(sym)
                if not q:
                    print(f"  ✗ {a['label']} [{sym}]: no data")
                    continue
                entry = build_cache_entry(a, sym, q)
                with cache_lock:
                    price_cache[a["key"]] = entry
                working_symbols[a["key"]] = sym
                working_sources[a["key"]] = "yfinance" if is_yf else "twelve"
                status = "LIVE" if q["is_market_open"] else "CLOSED"
                src    = "yf" if is_yf else "12d"
                print(f"  ✓ {a['label']:8s} {entry['price']:>12,.2f}  [{sym}][{src}]  {status}")
                worked = True
                break
            except Exception as e:
                print(f"  ✗ {a['label']} [{sym}]: {e}")
            time.sleep(0.2)
        if not worked:
            print(f"  ✗ {a['label']}: all symbols failed")

# ── Index poll loop — yfinance fallbacks every 15s ────────────────────────────
def poll_indices():
    while True:
        time.sleep(15)
        for key, source in list(working_sources.items()):
            if source != "yfinance":
                continue
            sym = working_symbols.get(key)
            a   = next((x for x in ASSETS if x["key"] == key), None)
            if not sym or not a:
                continue
            try:
                q = fetch_yfinance(sym)
                if not q:
                    continue
                with cache_lock:
                    price_cache[key] = build_cache_entry(a, sym, q)
            except:
                pass

# ── Twelve Data WebSocket — live ticks for gold + BTC ────────────────────────
sym_to_key = {}

def start_ws():
    def on_open(ws):
        global sym_to_key
        twelve_syms = {k: v for k, v in working_symbols.items()
                       if working_sources.get(k) == "twelve"}
        if not twelve_syms:
            return
        sym_to_key = {v: k for k, v in twelve_syms.items()}
        subs = ",".join(twelve_syms.values())
        ws.send(json.dumps({"action": "subscribe", "params": {"symbols": subs}}))
        print(f"\n  WebSocket LIVE: {subs}\n")

    def on_message(ws, msg):
        try:
            d = json.loads(msg)
            if d.get("event") == "price":
                sym   = d.get("symbol", "")
                price = float(d.get("price", 0))
                key   = sym_to_key.get(sym)
                if key and price:
                    with cache_lock:
                        if key in price_cache:
                            prev = price_cache[key].get("prev") or price_cache[key].get("open") or price
                            chg  = round(price - prev, 4)
                            pct  = round((chg / prev) * 100, 3) if prev else 0
                            price_cache[key]["price"] = round(price, 2)
                            price_cache[key]["chg"]   = round(chg, 2)
                            price_cache[key]["pct"]   = round(pct, 2)
        except: pass

    def on_error(ws, err): print(f"WS error: {err}")
    def on_close(ws, *a):
        print("WS closed — reconnecting in 10s…")
        time.sleep(10); start_ws()

    websocket.WebSocketApp(
        f"wss://ws.twelvedata.com/v1/quotes/price?apikey={TWELVE_KEY}",
        on_open=on_open, on_message=on_message,
        on_error=on_error, on_close=on_close,
    ).run_forever(ping_interval=30, ping_timeout=10)

# ── Macro indicators ──────────────────────────────────────────────────────────
macro_cache = {}
macro_lock  = threading.Lock()

def update_macro():
    while True:
        syms = ",".join(MACRO_SYMBOLS.values())
        try:
            r = requests.get("https://api.twelvedata.com/quote",
                params={"symbol": syms, "apikey": TWELVE_KEY}, timeout=8)
            data = r.json()
            if isinstance(data, dict):
                with macro_lock:
                    for name, sym in MACRO_SYMBOLS.items():
                        q = data.get(sym, {})
                        if q and q.get("status") != "error":
                            try:
                                price = float(q.get("close") or 0)
                                prev  = float(q.get("previous_close") or 0)
                                pct   = round(((price-prev)/prev)*100, 2) if prev else 0
                                macro_cache[name] = {"name": name, "price": round(price,3), "pct": pct}
                            except: pass
        except: pass
        time.sleep(120)

# ── SSE stream ────────────────────────────────────────────────────────────────
@app.route("/api/stream")
def stream():
    def generate():
        while True:
            with cache_lock:
                data = [price_cache[a["key"]] for a in ASSETS if a["key"] in price_cache]
            if data:
                yield f"data: {json.dumps(data)}\n\n"
            time.sleep(1)
    return Response(generate(), mimetype="text/event-stream",
        headers={"Cache-Control":"no-cache","X-Accel-Buffering":"no","Connection":"keep-alive"})

@app.route("/api/macro")
def macro():
    with macro_lock:
        return jsonify(list(macro_cache.values()))

# ── Economic calendar ─────────────────────────────────────────────────────────
@app.route("/api/calendar")
def calendar():
    try:
        today    = date.today().strftime("%Y-%m-%d")
        end_date = (date.today() + timedelta(days=3)).strftime("%Y-%m-%d")
        r = requests.get("https://finnhub.io/api/v1/calendar/economic",
            params={"from": today, "to": end_date, "token": FINNHUB_KEY}, timeout=8)
        events = r.json().get("economicCalendar", [])
        now_ts = time.time()
        out = []
        for e in events:
            if e.get("impact") not in ("high", "medium"):
                continue
            try:
                dt = datetime.strptime(e["time"], "%Y-%m-%d %H:%M:%S")
                ts = dt.replace(tzinfo=timezone.utc).timestamp()
                if ts >= now_ts - 3600:
                    out.append({"event": e.get("event",""), "time": e["time"],
                        "timestamp": ts, "impact": e.get("impact",""),
                        "country": e.get("country",""), "estimate": e.get("estimate",""),
                        "prev": e.get("prev",""), "actual": e.get("actual","")})
            except: pass
        return jsonify(sorted(out, key=lambda x: x["timestamp"])[:25])
    except Exception as e:
        return jsonify([])

# ── News ──────────────────────────────────────────────────────────────────────
def get_news(cats=None):
    cats = cats or ["general","forex","crypto"]
    seen, out = set(), []
    for cat in cats:
        try:
            r = requests.get("https://finnhub.io/api/v1/news",
                params={"category":cat,"token":FINNHUB_KEY}, timeout=6)
            for n in r.json()[:10]:
                h = n.get("headline","")
                if h and h not in seen:
                    seen.add(h)
                    out.append({"headline":h,"source":n.get("source",""),
                        "summary":n.get("summary","")[:250],"datetime":n.get("datetime",0)})
        except: pass
    return sorted(out, key=lambda x: x["datetime"], reverse=True)

@app.route("/api/news")
def news():
    return jsonify(get_news()[:20])

# ── Morning brief ─────────────────────────────────────────────────────────────
@app.route("/api/brief")
def brief():
    with cache_lock:
        prices = [price_cache.get(a["key"],{}) for a in ASSETS]
    with macro_lock:
        macro = list(macro_cache.values())
    price_ctx = "\n".join(
        f"  {p.get('label','?'):8s}: {p.get('price',0):>12,.2f}  ({p.get('pct',0):+.2f}%  H:{p.get('high',0):,.2f} L:{p.get('low',0):,.2f})"
        for p in prices if p)
    macro_ctx = "\n".join(
        f"  {m.get('name','?'):8s}: {m.get('price',0):>10,.3f}  ({m.get('pct',0):+.2f}%)"
        for m in macro if m)
    news_ctx = "\n".join(f"• [{n['source']}] {n['headline']}" for n in get_news()[:12])
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")

    prompt = f"""You are the AI analyst for a professional day trading desk. It is {now}.

LIVE PRICES:
{price_ctx or "  Prices loading..."}

MACRO:
{macro_ctx or "  Macro loading..."}

NEWS:
{news_ctx or "  No news"}

Write a morning brief. Use EXACTLY this format, no fluff:

OVERNIGHT SUMMARY
[1-2 sentences on what happened. Specific numbers.]

TODAY'S DOMINANT THEME
[One sentence. The single macro force driving everything today.]

MARKETS TO WATCH
Gold: [bullish/bearish/neutral — one line why]
NASDAQ: [one line]
Dow: [one line]
FTSE: [one line]
Bitcoin: [one line]

KEY RISKS TODAY
• [Most important risk — include time if known]
• [Second risk]

SESSION BIAS
[One sentence. Risk-on or risk-off? What's the play?]"""

    client = anthropic.Anthropic(api_key=CLAUDE_KEY)
    msg = client.messages.create(model="claude-haiku-4-5-20251001", max_tokens=600,
        messages=[{"role":"user","content":prompt}])
    return jsonify({"brief": msg.content[0].text, "timestamp": now})

# ── Deep analysis ─────────────────────────────────────────────────────────────
@app.route("/api/analyze/<key>")
def analyze(key):
    asset = next((a for a in ASSETS if a["key"]==key), None)
    if not asset: return jsonify({"error":"unknown"}), 404
    with cache_lock:
        pd = dict(price_cache.get(key, {}))
    with macro_lock:
        macro = list(macro_cache.values())
    macro_ctx = "\n".join(
        f"  {m.get('name','?'):8s}: {m.get('price',0):>10,.3f}  ({m.get('pct',0):+.2f}%)"
        for m in macro if m)
    drivers   = "\n".join(f"  • {d}" for d in DRIVERS.get(key, []))
    news_cats = ["crypto","general"] if key=="bitcoin" else ["forex","general"] if key in ["gold","ftse"] else ["general"]
    news_ctx  = "\n".join(f"• [{n['source']}] {n['headline']}" for n in get_news(news_cats)[:12])
    now       = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")

    prompt = f"""You are a senior market analyst covering {asset['name']}. It is {now}.

ASSET: {asset['name']} ({asset['label']})
PRICE: {pd.get('price',0):,.2f}
TODAY: {pd.get('pct',0):+.2f}%  |  HIGH: {pd.get('high',0):,.2f}  |  LOW: {pd.get('low',0):,.2f}  |  OPEN: {pd.get('open',0):,.2f}

MACRO:
{macro_ctx or "  Loading..."}

FUNDAMENTAL DRIVERS FOR {asset['name'].upper()}:
{drivers}

LATEST NEWS:
{news_ctx or "  No news"}

Respond in EXACTLY this format:

SENTIMENT: BULLISH / BEARISH / NEUTRAL — [one crisp sentence: the primary reason right now]

DRIVERS:
1. [Most important driver with specific current data]
2. [Second driver with specific numbers or news]
3. [Third driver — context or confirmation]

LEVELS:
Support: [exact price] — [one-line reason]
Resistance: [exact price] — [one-line reason]

WATCH:
• [Most important upcoming catalyst — include time/date if known]
• [Second thing to monitor]

BIAS: LONG / SHORT / NEUTRAL — [one sentence: entry context, what invalidates it, key level]

No hedging. No disclaimers. Specific and direct."""

    client = anthropic.Anthropic(api_key=CLAUDE_KEY)
    msg = client.messages.create(model="claude-haiku-4-5-20251001", max_tokens=550,
        messages=[{"role":"user","content":prompt}])
    return jsonify({"key":key,"name":asset["name"],"label":asset["label"],
        "analysis":msg.content[0].text,"price":pd,"timestamp":now})

# ── AI chat ───────────────────────────────────────────────────────────────────
@app.route("/api/ask", methods=["POST"])
def ask():
    q = (request.json or {}).get("question","").strip()
    if not q: return jsonify({"error":"empty"}), 400
    with cache_lock:
        prices = [price_cache.get(a["key"],{}) for a in ASSETS]
    with macro_lock:
        macro = list(macro_cache.values())
    price_ctx = "\n".join(
        f"  {p.get('label','?'):8s}: {p.get('price',0):>12,.2f}  ({p.get('pct',0):+.2f}%)"
        for p in prices if p)
    macro_ctx = "\n".join(
        f"  {m.get('name','?'):8s}: {m.get('price',0):>10,.3f}  ({m.get('pct',0):+.2f}%)"
        for m in macro if m)
    news_ctx = "\n".join(f"• [{n['source']}] {n['headline']}" for n in get_news()[:15])
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")

    prompt = f"""Professional day trader and macro analyst. {now}.

PRICES:
{price_ctx}

MACRO:
{macro_ctx}

NEWS:
{news_ctx}

QUESTION: {q}

3-5 sentences. Specific prices and data. Clear trading takeaway. No disclaimers."""

    client = anthropic.Anthropic(api_key=CLAUDE_KEY)
    msg = client.messages.create(model="claude-haiku-4-5-20251001", max_tokens=350,
        messages=[{"role":"user","content":prompt}])
    return jsonify({"answer": msg.content[0].text, "timestamp": now})

@app.route("/")
def index(): return send_file(os.path.join(BASE_DIR, "trading_live.html"))

# ── Startup ───────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    print("\n" + "═"*50)
    print("  TRADEAI PRO  →  http://localhost:8080")
    print("═"*50)
    print("\n  Fetching initial prices…")
    init_prices()
    print("\n  Starting background threads…")
    threading.Thread(target=start_ws,      daemon=True).start()
    threading.Thread(target=poll_indices,  daemon=True).start()
    threading.Thread(target=update_macro,  daemon=True).start()
    print("  Starting server…\n")
    port = int(os.environ.get("PORT", 8080))
    app.run(host="0.0.0.0", port=port, debug=False, threaded=True)
