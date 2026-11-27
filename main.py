# -*- coding: utf-8 -*-
"""
Simple Crypto Analyzer Bot
Clean, accurate, focused on signal quality — no subscriptions/payments/DB complexity.
"""

import os, asyncio, logging, time
from collections import OrderedDict

import aiohttp
import pandas as pd
from telegram import Update
from telegram.constants import ParseMode
from telegram.ext import Application, CommandHandler, MessageHandler, ContextTypes, filters

# ═════════ CONFIG ═════════
BOT_TOKEN     = (os.getenv("TELEGRAM_BOT_TOKEN") or os.getenv("BOT_TOKEN") or "").strip()
NOBITEX_BASE  = os.getenv("NOBITEX_BASE_URL", "https://apiv2.nobitex.ir").rstrip("/")
HTTP_TIMEOUT  = int(os.getenv("HTTP_TIMEOUT", "20"))
CACHE_TTL     = int(os.getenv("CACHE_TTL", "60"))

MIN_SCORE = 60        # حداقل امتیاز سیگنال
MIN_RR    = 1.5       # حداقل نسبت پاداش/ریسک
MIN_ADX   = 18        # حداقل قدرت روند

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger("analyzer")

# ═════════ CACHE ═════════
class TTLCache:
    def __init__(self, maxsize=512):
        self._d = OrderedDict(); self._max = maxsize
    def get(self, key, ttl):
        item = self._d.get(key)
        if not item: return None
        ts, val = item
        if time.monotonic() - ts >= ttl:
            self._d.pop(key, None); return None
        self._d.move_to_end(key); return val
    def set(self, key, val):
        self._d[key] = (time.monotonic(), val); self._d.move_to_end(key)
        while len(self._d) > self._max: self._d.popitem(last=False)

CACHE = TTLCache()
SESSION = None

async def get_session():
    global SESSION
    if SESSION is None or SESSION.closed:
        SESSION = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=HTTP_TIMEOUT),
            connector=aiohttp.TCPConnector(limit=20, ttl_dns_cache=300),
            headers={"User-Agent": "SimpleAnalyzerBot/1.0"},
        )
    return SESSION

async def http_json(url, params=None, ttl=CACHE_TTL):
    key = (url, tuple(sorted((params or {}).items())))
    cached = CACHE.get(key, ttl)
    if cached is not None: return cached
    try:
        s = await get_session()
        async with s.get(url, params=params) as r:
            if r.status == 200:
                data = await r.json(content_type=None)
                CACHE.set(key, data); return data
            log.warning("HTTP %s %s", r.status, url)
    except Exception as e:
        log.warning("HTTP error: %s", e)
    return None

# ═════════ SYMBOL ═════════
def norm(symbol):
    s = (symbol or "").strip().upper().replace("/","").replace("-","").replace("_","")
    for suf in ("USDT","USDC","USD"):
        if s.endswith(suf) and len(s) > len(suf): s = s[:-len(suf)]
    return s

# ═════════ DATA ═════════
async def fetch_market_stats():
    data = await http_json(f"{NOBITEX_BASE}/market/stats", {"dstCurrency": "usdt"}, ttl=120)
    stats = (data or {}).get("stats") or {}
    rows = []
    for key, item in stats.items():
        if not isinstance(item, dict) or "-" not in key: continue
        base, quote = key.lower().split("-", 1)
        if quote != "usdt": continue
        price = _f(item.get("latest") or item.get("dayClose"))
        vol   = _f(item.get("volumeDst"))
        if price <= 0 or vol <= 0: continue
        rows.append({"symbol": base.upper(), "price": price,
                     "change24": _f(item.get("dayChange")), "volume": vol,
                     "high": _f(item.get("dayHigh")), "low": _f(item.get("dayLow"))})
    rows.sort(key=lambda x: x["volume"], reverse=True)
    return rows

async def fetch_candles(symbol, resolution="60", limit=300):
    """resolution: 60=1h, 240=4h, D=1d"""
    sym = norm(symbol)
    key = ("candles", sym, resolution, limit)
    cached = CACHE.get(key, 60)
    if cached is not None: return cached
    params = {"symbol": f"{sym}USDT", "resolution": resolution,
              "to": str(int(time.time())), "countback": str(limit)}
    data = await http_json(f"{NOBITEX_BASE}/market/udf/history", params, ttl=60)
    if not data or data.get("s") != "ok": return None
    try:
        keys = ("o","h","l","c","v")
        n = min(len(data.get("t") or []), *(len(data.get(k) or []) for k in keys))
        if n < 50: return None
        df = pd.DataFrame({"ts": data["t"][:n],
                           "open": data["o"][:n], "high": data["h"][:n],
                           "low": data["l"][:n],  "close": data["c"][:n],
                           "volume": data["v"][:n]})
        for col in ("open","high","low","close","volume"):
            df[col] = pd.to_numeric(df[col], errors="coerce")
        df["ts"] = pd.to_numeric(df["ts"], errors="coerce")
        df = df.dropna().drop_duplicates("ts").sort_values("ts").reset_index(drop=True)
        CACHE.set(key, df); return df
    except Exception as e:
        log.warning("candle parse: %s", e); return None

# ═════════ INDICATORS ═════════
def _f(v, default=0.0):
    try:
        x = float(v); return default if pd.isna(x) else x
    except Exception: return default

def _wilder(series, period):
    arr = pd.Series(series).astype(float).values
    out = [float("nan")] * len(arr)
    if len(arr) < period: return pd.Series(out)
    seed_end = None
    for i in range(period - 1, len(arr)):
        w = arr[i-period+1:i+1]
        if not any(pd.isna(v) for v in w):
            out[i] = float(sum(w) / period); seed_end = i; break
    if seed_end is None: return pd.Series(out)
    for i in range(seed_end + 1, len(arr)):
        v = arr[i]
        out[i] = (out[i-1]*(period-1) + v)/period if not pd.isna(v) else out[i-1]
    return pd.Series(out)

def rsi(close, period=14):
    d = close.diff()
    ag = _wilder(d.clip(lower=0), period)
    al = _wilder(-d.clip(upper=0), period)
    rs = ag / al.replace(0, float("nan"))
    r = 100 - 100/(1+rs)
    r = r.where(al != 0, 100.0).where(ag != 0, 0.0)
    return r.fillna(50.0)

def atr(df, period=14):
    tr = pd.concat([df["high"]-df["low"],
                    (df["high"]-df["close"].shift()).abs(),
                    (df["low"]-df["close"].shift()).abs()], axis=1).max(axis=1)
    return _wilder(tr, period)

def adx(df, period=14):
    up, down = df["high"].diff(), -df["low"].diff()
    pdm = up.where((up > down) & (up > 0), 0.0)
    mdm = down.where((down > up) & (down > 0), 0.0)
    tr = pd.concat([df["high"]-df["low"],
                    (df["high"]-df["close"].shift()).abs(),
                    (df["low"]-df["close"].shift()).abs()], axis=1).max(axis=1)
    a = _wilder(tr, period)
    pdi = 100 * _wilder(pdm, period) / a.replace(0, float("nan"))
    mdi = 100 * _wilder(mdm, period) / a.replace(0, float("nan"))
    dx  = 100 * (pdi - mdi).abs() / (pdi + mdi).replace(0, float("nan"))
    return _wilder(dx, period), pdi, mdi

def compute_indicators(df):
    if df is None or len(df) < 60: return None
    c, h, l, v = df["close"], df["high"], df["low"], df["volume"]
    price = float(c.iloc[-1])
    ema9   = c.ewm(span=9,   adjust=False).mean()
    ema21  = c.ewm(span=21,  adjust=False).mean()
    ema50  = c.ewm(span=50,  adjust=False).mean()
    ema200 = c.ewm(span=200, adjust=False, min_periods=200).mean()
    r      = rsi(c, 14)
    macd   = c.ewm(span=12, adjust=False).mean() - c.ewm(span=26, adjust=False).mean()
    msig   = macd.ewm(span=9, adjust=False).mean()
    mhist  = macd - msig
    a      = atr(df, 14)
    adx_v, pdi, mdi = adx(df, 14)
    bbm = c.rolling(20).mean(); bbs = c.rolling(20).std(ddof=0)
    bbu, bbl = bbm + 2*bbs, bbm - 2*bbs
    vma = v.rolling(20).mean()
    vol_ratio = float(v.iloc[-1]/vma.iloc[-1]) if vma.iloc[-1] > 0 else 0.0
    return {"price": price, "ema9": float(ema9.iloc[-1]), "ema21": float(ema21.iloc[-1]),
            "ema50": float(ema50.iloc[-1]),
            "ema200": float(ema200.iloc[-1]) if pd.notna(ema200.iloc[-1]) else None,
            "rsi": _f(r.iloc[-1], 50), "macd": float(macd.iloc[-1]),
            "macd_sig": float(msig.iloc[-1]), "macd_hist": float(mhist.iloc[-1]),
            "macd_hist_prev": _f(mhist.iloc[-2], float(mhist.iloc[-1])),
            "atr": _f(a.iloc[-1]), "adx": _f(adx_v.iloc[-1]),
            "plus_di": _f(pdi.iloc[-1]), "minus_di": _f(mdi.iloc[-1]),
            "bb_upper": _f(bbu.iloc[-1], price), "bb_mid": _f(bbm.iloc[-1], price),
            "bb_lower": _f(bbl.iloc[-1], price), "vol_ratio": vol_ratio,
            "support": float(l.tail(30).min()), "resistance": float(h.tail(30).max())}

# ═════════ SIGNAL ENGINE ═════════
def evaluate(ind):
    price = ind["price"]
    e21, e50, e200 = ind["ema21"], ind["ema50"], ind["ema200"]
    r, adx_v, mh, mh_prev = ind["rsi"], ind["adx"], ind["macd_hist"], ind["macd_hist_prev"]
    pdi, mdi = ind["plus_di"], ind["minus_di"]
    bb_u, bb_l, vol_r, atr_v = ind["bb_upper"], ind["bb_lower"], ind["vol_ratio"], ind["atr"]

    bull, bear = 0.0, 0.0
    rb, rs = [], []

    # Trend
    if e200 is not None and price > e21 > e50 > e200:
        bull += 22; rb.append("EMA چیدمان صعودی (قیمت>21>50>200)")
    elif e200 is not None and price < e21 < e50 < e200:
        bear += 22; rs.append("EMA چیدمان نزولی (قیمت<21<50<200)")
    elif price > e50:
        bull += 8; rb.append("قیمت بالای EMA50")
    elif price < e50:
        bear += 8; rs.append("قیمت زیر EMA50")

    # Momentum
    if mh > mh_prev and ind["macd"] > ind["macd_sig"]:
        bull += 12; rb.append("MACD صعودی و مومنتوم مثبت")
    elif mh < mh_prev and ind["macd"] < ind["macd_sig"]:
        bear += 12; rs.append("MACD نزولی و مومنتوم منفی")

    # RSI
    if 50 <= r <= 68:
        bull += 8; rb.append(f"RSI سالم ({r:.0f})")
    elif r > 72:
        bear += 6; rs.append(f"RSI بیش‌خرید ({r:.0f})")
    elif r < 32:
        bull += 4; rb.append(f"RSI اشباع فروش ({r:.0f}) — نیازمند تأیید")
    elif 35 <= r < 48:
        bear += 5; rs.append(f"RSI ضعیف ({r:.0f})")

    # ADX / DI
    if adx_v >= 20:
        if pdi > mdi: bull += 10; rb.append(f"ADX قوی با +DI ({adx_v:.0f})")
        else:          bear += 10; rs.append(f"ADX قوی با -DI ({adx_v:.0f})")

    # Volume
    if vol_r >= 1.3:
        if price > ind["ema9"]: bull += 6; rb.append(f"حجم تأیید صعودی ({vol_r:.1f}×)")
        else:                    bear += 6; rs.append(f"حجم تأیید نزولی ({vol_r:.1f}×)")

    # Bollinger
    if bb_u > bb_l:
        pos = (price - bb_l)/(bb_u - bb_l) * 100
        if pos > 75: bear += 4; rs.append(f"قیمت در سقف باند بولینگر ({pos:.0f}%)")
        elif pos < 25: bull += 4; rb.append(f"قیمت در کف باند بولینگر ({pos:.0f}%)")

    # Extension
    if atr_v > 0:
        ext = (price - e21) / atr_v
        if ext > 2.2: bull -= 12; rs.append("کشیدگی بیش از حد از EMA21 (ریسک ورود دیرهنگام)")
        elif ext < -2.5: bear -= 10; rb.append("کشیدگی نزولی زیاد از EMA21 (احتمال بازگشت)")

    edge = bull - bear
    direction = "BUY" if edge > 8 else "SELL" if edge < -8 else "NEUTRAL"
    return {"direction": direction, "score": max(bull, bear), "edge": edge,
            "reasons_bull": rb, "reasons_bear": rs}

def build_levels(ind, direction):
    price = ind["price"]; atr_v = max(ind["atr"], price*0.001)
    if direction == "BUY":
        stop = min(ind["support"], price - 1.5*atr_v)
        risk = price - stop
        targets = [price + risk*k for k in (1.5, 2.5, 3.5)]
    else:
        stop = max(ind["resistance"], price + 1.5*atr_v)
        risk = stop - price
        targets = [price - risk*k for k in (1.5, 2.5, 3.5)]
    rr = abs((targets[1]-price)/risk) if risk > 0 else 0
    return {"entry": price, "stop": stop, "targets": targets, "rr": rr}

def confluence(tf_results):
    valid = {tf: r for tf, r in tf_results.items() if r}
    if not valid: return {"direction":"NEUTRAL","confidence":0,"score":0,"agreement":0}
    dirs   = [v["direction"] for v in valid.values()]
    buys, sells = dirs.count("BUY"), dirs.count("SELL")
    total  = len(dirs)
    agreement = max(buys, sells)/total*100 if total else 0
    avg = sum(v["score"] for v in valid.values())/len(valid)
    if buys >= 2 and sells == 0 and agreement >= 66:
        return {"direction":"BUY","confidence":min(100, avg+10),"score":avg,"agreement":agreement}
    if sells >= 2 and buys == 0 and agreement >= 66:
        return {"direction":"SELL","confidence":min(100, avg+10),"score":avg,"agreement":agreement}
    return {"direction":"NEUTRAL","confidence":0,"score":avg,"agreement":agreement}

# ═════════ FORMAT ═════════
def fmt_price(v):
    v = _f(v)
    if v == 0: return "0"
    if abs(v) >= 1000: return f"{v:,.2f}"
    if abs(v) >= 1:    return f"{v:,.4f}"
    return f"{v:.8f}".rstrip("0").rstrip(".")

def make_report(symbol, tf_results, conf, market):
    price = (tf_results.get("1H") or {}).get("price", 0)
    lines = [f"📊 <b>تحلیل {symbol}/USDT</b>",
             f"قیمت: <b>{fmt_price(price)}</b> USDT"]
    if market:
        ch = market.get("change24", 0)
        emoji = "🟢" if ch >= 0 else "🔴"
        lines.append(f"۲۴ ساعت: {emoji} <b>{ch:+.2f}%</b> | حجم: {market.get('volume',0):,.0f}")

    de = {"BUY":"🟢","SELL":"🔴","NEUTRAL":"⚪️"}
    for tf in ("1D","4H","1H"):
        r = tf_results.get(tf)
        if not r: continue
        lines.append(f"{tf}: {de[r['direction']]} {r['direction']} (امتیاز {r['score']:.0f})")

    final = conf["direction"]
    if final == "NEUTRAL":
        lines.append(f"\n⚪️ <b>سیگنال: انتظار</b>")
        lines.append(f"توافق تایم‌فریم‌ها: {conf['agreement']:.0f}%")
        lines.append("شرایط کافی برای ورود فراهم نیست.")
        return "\n".join(lines)

    ind_1h = tf_results.get("1H")
    if not ind_1h:
        lines.append("\n⚪️ سیگنال: انتظار (داده 1H کافی نیست)")
        return "\n".join(lines)

    if conf["score"] < MIN_SCORE:
        lines.append(f"\n⚠️ سیگنال ضعیف — امتیاز {conf['score']:.0f} < {MIN_SCORE}")
        return "\n".join(lines)

    lv = build_levels(ind_1h, final)
    if lv["rr"] < MIN_RR:
        lines.append(f"\n⚠️ سیگنال رد شد — R/R {lv['rr']:.2f} < {MIN_RR}")
        return "\n".join(lines)

    emoji = "🟢" if final == "BUY" else "🔴"
    lines.append(f"\n{emoji} <b>سیگنال: {final}</b> (اطمینان {conf['confidence']:.0f}%)")
    lines.append(f"ورود: <b>{fmt_price(lv['entry'])}</b>")
    lines.append(f"حد ضرر: <b>{fmt_price(lv['stop'])}</b>")
    lines.append(f"هدف ۱: {fmt_price(lv['targets'][0])}")
    lines.append(f"هدف ۲: {fmt_price(lv['targets'][1])}")
    lines.append(f"هدف ۳: {fmt_price(lv['targets'][2])}")
    lines.append(f"R/R: <b>{lv['rr']:.2f}</b>")

    reasons = ind_1h.get("reasons_bull" if final=="BUY" else "reasons_bear", [])
    if reasons:
        lines.append("\n<b>دلایل:</b>")
        for x in reasons[:5]: lines.append(f"• {x}")

    lines.append("\n⚠️ تحلیل آموزشی است، توصیه سرمایه‌گذاری نیست.")
    return "\n".join(lines)

# ═════════ ANALYSIS PIPELINE ═════════
_SCAN_SEM = asyncio.Semaphore(3)

async def analyze_symbol(symbol):
    async with _SCAN_SEM:
        sym = norm(symbol)
        if not sym: return None
        try:
            market_rows = await fetch_market_stats()
            market = next((m for m in market_rows if m["symbol"] == sym), None)
            frames_raw = await asyncio.gather(
                fetch_candles(sym, "60", 300),
                fetch_candles(sym, "240", 200),
                fetch_candles(sym, "D", 200),
                return_exceptions=True,
            )
            frames = {"1H": frames_raw[0], "4H": frames_raw[1], "1D": frames_raw[2]}
            tf_results = {}
            for tf, df in frames.items():
                if isinstance(df, Exception) or df is None: continue
                ind = compute_indicators(df)
                if not ind: continue
                ev = evaluate(ind)
                tf_results[tf] = {**ind, **ev}
            if not tf_results: return None
            conf = confluence(tf_results)
            return make_report(sym, tf_results, conf, market)
        except Exception as e:
            log.exception("analyze %s: %s", sym, e); return None

# ═════════ HANDLERS ═════════
async def cmd_start(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "👋 <b>ربات تحلیل‌گر کریپتو</b>\n\n"
        "دستورات:\n"
        "/analyze BTC — تحلیل یک ارز\n"
        "/scan — اسکن ۱۰ ارز برتر\n"
        "/help — راهنما\n\n"
        "⚠️ تحلیل آموزشی است، توصیه سرمایه‌گذاری نیست.",
        parse_mode=ParseMode.HTML,
    )

async def cmd_help(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "<b>راهنما</b>\n\n"
        "• <code>/analyze BTC</code> — تحلیل کامل\n"
        "• <code>/scan</code> — اسکن خودکار\n\n"
        "<b>منطق تحلیل:</b>\n"
        "• ۳ تایم‌فریم (1H، 4H، 1D)\n"
        "• EMA، RSI، MACD، ADX، ATR، بولینگر، حجم\n"
        "• سیگنال فقط با توافق ≥۲ تایم‌فریم\n"
        f"• حداقل R/R: {MIN_RR}",
        parse_mode=ParseMode.HTML,
    )

async def cmd_analyze(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not ctx.args:
        await update.message.reply_text("استفاده: /analyze BTC")
        return
    sym = ctx.args[0].upper()
    msg = await update.message.reply_text(f"⏳ در حال تحلیل {sym}...")
    text = await analyze_symbol(sym)
    if not text:
        await msg.edit_text(f"❌ داده‌ای برای {sym} پیدا نشد یا تاریخچه کافی نیست.")
        return
    await msg.edit_text(text, parse_mode=ParseMode.HTML, disable_web_page_preview=True)

async def cmd_scan(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    msg = await update.message.reply_text("🔍 در حال اسکن بازار...")
    try:
        market = await fetch_market_stats()
        if not market:
            await msg.edit_text("❌ دریافت داده بازار ناموفق."); return
        top = market[:10]
        results = await asyncio.gather(*(analyze_symbol(m["symbol"]) for m in top),
                                        return_exceptions=True)
        signals = []
        for m, txt in zip(top, results):
            if isinstance(txt, Exception) or not txt: continue
            if "🟢 <b>سیگنال: BUY</b>" in txt:
                signals.append((m["symbol"], "BUY"))
            elif "🔴 <b>سیگنال: SELL</b>" in txt:
                signals.append((m["symbol"], "SELL"))
        lines = ["🔍 <b>اسکن بازار</b>\n"]
        if not signals:
            lines.append("⚪️ سیگنال معتبری پیدا نشد.")
        else:
            lines.append(f"✅ {len(signals)} سیگنال:\n")
            for sym, d in signals[:8]:
                emoji = "🟢" if d == "BUY" else "🔴"
                lines.append(f"{emoji} <b>{sym}</b> — {d}")
            lines.append("\nجزئیات: /analyze SYMBOL")
        await msg.edit_text("\n".join(lines), parse_mode=ParseMode.HTML)
    except Exception:
        log.exception("scan error")
        await msg.edit_text("❌ خطا در اسکن.")

# ═════════ MAIN ═════════
def main():
    if not BOT_TOKEN:
        print("TELEGRAM_BOT_TOKEN is not set"); return
    app = Application.builder().token(BOT_TOKEN).build()
    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("help", cmd_help))
    app.add_handler(CommandHandler("analyze", cmd_analyze))
    app.add_handler(CommandHandler("scan", cmd_scan))
    async def on_text(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
        t = (update.message.text or "").strip()
        if 2 <= len(t) <= 12 and t.replace(".","").replace("-","").isalnum():
            ctx.args = [t]
            await cmd_analyze(update, ctx)
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, on_text))
    log.info("Bot starting...")
    app.run_polling(drop_pending_updates=True)

if __name__ == "__main__":
    main()
