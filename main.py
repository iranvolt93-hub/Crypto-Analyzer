# -*- coding: utf-8 -*-
"""
Crypto / Global Gold / Iran 18K Gold Telegram Analyzer
MARKET AI v21.1 PRO — Balanced MTF Signals + Risk Management
"""

import os, re, sqlite3, shutil, asyncio, logging, time, json
from pathlib import Path
from collections import OrderedDict
from datetime import datetime, timedelta, timezone
from html import escape
from zoneinfo import ZoneInfo

import aiohttp
import pandas as pd
from bs4 import BeautifulSoup

from telegram import (Update, InlineKeyboardButton, InlineKeyboardMarkup, ReplyKeyboardMarkup)
from telegram.constants import ParseMode
from telegram.ext import (Application, CommandHandler, MessageHandler,
                          CallbackQueryHandler, ContextTypes, filters)

# ═════════ PRO ANALYSIS IMPORTS ═════════
try:
    from pro_analysis import (
        detect_candlestick_patterns, detect_chart_patterns,
        fibonacci_levels, pivot_points, pivot_point_multi,
        cluster_support_resistance, volume_analysis,
        correlation_with_btc, confluence_score,
        position_sizing, risk_reward_targets,
    )
except ImportError:
    # Self-contained compatibility layer. If pro_analysis.py is deployed beside main.py,
    # the full module above is used; otherwise the bot still starts with transparent,
    # price/volume-derived supporting analysis rather than crashing at import time.
    def _pa_frame(df):
        return df is not None and len(df) >= 25 and all(k in df.columns for k in ("high", "low", "close"))

    def detect_candlestick_patterns(df):
        if not _pa_frame(df) or len(df) < 3: return []
        x=df.tail(3).reset_index(drop=True); o=float(x.open.iloc[-1]) if "open" in x else float(x.close.iloc[-2])
        c=float(x.close.iloc[-1]); h=float(x.high.iloc[-1]); l=float(x.low.iloc[-1])
        body=abs(c-o); span=max(h-l,1e-12); lower=min(o,c)-l; upper=h-max(o,c)
        out=[]
        if c>o and lower>body*1.8 and upper<body*0.8:
            out.append({"name_fa":"چکش صعودی احتمالی","bias":"BULLISH","desc":"سایه پایینی بلند؛ نیازمند تأیید کندل بعدی"})
        elif c<o and upper>body*1.8 and lower<body*0.8:
            out.append({"name_fa":"ستاره نزولی احتمالی","bias":"BEARISH","desc":"سایه بالایی بلند؛ نیازمند تأیید کندل بعدی"})
        elif c>o and float(x.close.iloc[-2])<float(x.open.iloc[-2]) and c>=float(x.open.iloc[-2]) and o<=float(x.close.iloc[-2]):
            out.append({"name_fa":"پوشای صعودی","bias":"BULLISH","desc":"بدنه کندل جاری بدنه قبلی را پوشانده است"})
        elif c<o and float(x.close.iloc[-2])>float(x.open.iloc[-2]) and o>=float(x.close.iloc[-2]) and c<=float(x.open.iloc[-2]):
            out.append({"name_fa":"پوشای نزولی","bias":"BEARISH","desc":"بدنه کندل جاری بدنه قبلی را پوشانده است"})
        return out

    def detect_chart_patterns(df):
        if not _pa_frame(df) or len(df)<40: return []
        c=pd.to_numeric(df.close,errors="coerce").dropna(); a=float(c.iloc[-1]); ma=float(c.tail(20).mean()); old=float(c.iloc[-20:].head(5).mean())
        if a>ma and ma>old: return [{"name_fa":"ساختار صعودی کوتاه‌مدت","bias":"BULLISH","strength":58,"desc":"میانگین کوتاه‌مدت بالاتر از بخش ابتدایی بازه است"}]
        if a<ma and ma<old: return [{"name_fa":"ساختار نزولی کوتاه‌مدت","bias":"BEARISH","strength":58,"desc":"میانگین کوتاه‌مدت پایین‌تر از بخش ابتدایی بازه است"}]
        return []

    def fibonacci_levels(df):
        if not _pa_frame(df): return {}
        hi=float(pd.to_numeric(df.high,errors="coerce").tail(100).max()); lo=float(pd.to_numeric(df.low,errors="coerce").tail(100).min()); cur=float(df.close.iloc[-1]); span=hi-lo
        if span<=0:return {}
        levels=[{"ratio":r,"value":hi-span*r,"distance_pct":abs(cur-(hi-span*r))/cur*100 if cur else 999} for r in (0.236,0.382,0.5,0.618,0.786)]
        return {"levels":levels,"nearest":min(levels,key=lambda z:z["distance_pct"])}

    def pivot_points(df):
        if not _pa_frame(df): return {}
        h=float(df.high.iloc[-2] if len(df)>1 else df.high.iloc[-1]); l=float(df.low.iloc[-2] if len(df)>1 else df.low.iloc[-1]); c=float(df.close.iloc[-2] if len(df)>1 else df.close.iloc[-1]); p=(h+l+c)/3
        return {"pivot":p,"r1":2*p-l,"s1":2*p-h,"r2":p+(h-l),"s2":p-(h-l)}

    def pivot_point_multi(df): return {"standard":pivot_points(df)}

    def cluster_support_resistance(df):
        if not _pa_frame(df): return {}
        cur=float(df.close.iloc[-1]); lows=pd.to_numeric(df.low,errors="coerce").tail(80); highs=pd.to_numeric(df.high,errors="coerce").tail(80)
        supports=[float(v) for v in lows.nsmallest(3).tolist() if v<cur]
        resistances=[float(v) for v in highs.nlargest(3).tolist() if v>cur]
        return {"supports":[{"level":v,"touches":1} for v in supports],"resistances":[{"level":v,"touches":1} for v in resistances]}

    def volume_analysis(df):
        if df is None or "volume" not in df or len(df)<20:return {}
        v=pd.to_numeric(df.volume,errors="coerce"); avg=float(v.tail(20).mean()); ratio=float(v.iloc[-1]/avg) if avg>0 else 1.0
        c=float(df.close.iloc[-1]); prev=float(df.close.iloc[-2]); verdict="BUYING_PRESSURE" if ratio>1.2 and c>prev else "SELLING_PRESSURE" if ratio>1.2 and c<prev else "NEUTRAL"
        return {"verdict":verdict,"vsa":"NONE","volume_ratio":ratio,"obv_divergence":"NONE"}

    def correlation_with_btc(df, btc_df):
        try:
            if df is None or btc_df is None or len(df)<25 or len(btc_df)<25:return None
            a=pd.to_numeric(df.close,errors="coerce").pct_change().dropna(); b=pd.to_numeric(btc_df.close,errors="coerce").pct_change().dropna(); n=min(len(a),len(b)); corr=float(a.tail(n).reset_index(drop=True).corr(b.tail(n).reset_index(drop=True)))
            return {"correlation":corr,"verdict":"همبستگی مثبت" if corr>0.5 else "همبستگی منفی" if corr<-.5 else "همبستگی ضعیف/متوسط"}
        except Exception:return None

    def confluence_score(ta=None,candles=None,patterns=None,fib=None,pivots=None,vol=None,sr=None):
        scores=[]
        if ta:
            scores.append(65 if ta.get("trend") in ("BULLISH","BULLISH_WEAK") else 45 if ta.get("trend")=="NEUTRAL" else 30)
            scores.append(65 if float(ta.get("macd_hist",0) or 0)>0 else 35)
            scores.append(65 if 40<=float(ta.get("rsi",50) or 50)<=70 else 40)
        if candles: scores.append(65 if any(x.get("bias")=="BULLISH" for x in candles) else 45)
        if patterns: scores.append(65 if any(x.get("bias")=="BULLISH" for x in patterns) else 45)
        if vol: scores.append(65 if vol.get("verdict")=="BUYING_PRESSURE" else 48)
        score=int(round(sum(scores)/len(scores))) if scores else 50
        bias="BULLISH" if score>=60 else "BEARISH" if score<=40 else "NEUTRAL"
        return {"score":score,"bias":bias,"layers":[{"layer":"روند/مومنتوم","score":float(v)} for v in scores[:6]]}

    def position_sizing(entry,stop,account_size=1000.0,risk_pct=1.0,atr=0.0):
        risk=abs(float(entry)-float(stop)); budget=float(account_size)*float(risk_pct)/100.0; qty=budget/risk if risk>0 else 0.0
        return {"quantity":qty,"position_value":qty*float(entry),"max_loss":budget,"risk_pct_per_unit":risk/float(entry)*100 if entry else 0.0}

    def risk_reward_targets(entry,stop,atr,direction="BUY"):
        risk=abs(float(entry)-float(stop)); sign=1 if direction=="BUY" else -1
        return [float(entry)+sign*risk*m for m in (1.5,2.5,3.5)] if risk>0 else []

# ═════════ CONFIG ═════════
BOT_TOKEN = (os.getenv("TELEGRAM_BOT_TOKEN") or os.getenv("BOT_TOKEN") or "").strip()

ADMIN_IDS = set()
_admin_raw = os.getenv("ADMIN_IDS", "").strip() or os.getenv("ADMIN_ID", "").strip()
for x in _admin_raw.split(","):
    try:
        if x.strip(): ADMIN_IDS.add(int(x.strip()))
    except ValueError:
        print(f"Invalid admin id ignored: {x!r}")

DB_PATH = os.getenv("DB_PATH", "/data/crypto_bot.db").strip()
BACKUP_DIR = os.getenv("BACKUP_DIR", "/data/backups").strip()
BACKUP_INTERVAL_SECONDS = max(900, int(os.getenv("BACKUP_INTERVAL_SECONDS", "21600")))
BACKUP_RETENTION = max(3, int(os.getenv("BACKUP_RETENTION", "14")))
AUTO_RESTORE_BACKUP = os.getenv("AUTO_RESTORE_BACKUP", "1").lower() not in {"0","false","no"}

HTTP_TIMEOUT = max(5, int(os.getenv("HTTP_TIMEOUT", "15")))
CACHE_SECONDS = max(10, int(os.getenv("CACHE_SECONDS", "45")))
PRICE_CACHE_SECONDS = max(10, int(os.getenv("PRICE_CACHE_SECONDS", "20")))
ANALYSIS_CACHE_SECONDS = max(15, int(os.getenv("ANALYSIS_CACHE_SECONDS", "45")))

ALERT_INTERVAL_SECONDS = max(300, int(os.getenv("ALERT_INTERVAL_SECONDS", "600")))
MAX_WATCHLIST = max(1, int(os.getenv("MAX_WATCHLIST", "100")))
GOLD_HISTORY_INTERVAL_SECONDS = max(60, int(os.getenv("GOLD_HISTORY_INTERVAL_SECONDS", "300")))
GOLD_MIN_HISTORY_POINTS = max(50, int(os.getenv("GOLD_MIN_HISTORY_POINTS", "50")))
# Balanced signal policy: earlier entries are allowed, while liquidity, stop and RR checks remain.
SIGNAL_MIN_SCORE = 66
ALERT_OPPORTUNITY_MIN = 64
ALERT_STRENGTH_MIN = 50
ALERT_PROBABILITY_MIN = 50
ALERT_RSI_MIN = 36
ALERT_RSI_MAX = 77
ALERT_MIN_TURNOVER = 0.008
SIGNAL_CONFIRMATIONS_REQUIRED = 2
SIGNAL_CONFIRM_TIMEFRAME = "15m"
SIGNAL_FAST_TRACK_SCORE = 76

ADX_MIN_TREND = 14
MIN_RR_RATIO = 1.35
MIN_TURNOVER_SIGNAL = 0.008
MAX_DAILY_SIGNALS_PER_USER = max(1, min(10, int(os.getenv("MAX_DAILY_SIGNALS_PER_USER", "2"))))

MARKET_SCAN_PAGES = max(1, min(10, int(os.getenv("MARKET_SCAN_PAGES", "2"))))
MARKET_SCAN_PER_PAGE = max(50, min(250, int(os.getenv("MARKET_SCAN_PER_PAGE", "250"))))
MARKET_SCAN_TOP = max(5, min(30, int(os.getenv("MARKET_SCAN_TOP", "10"))))
MARKET_SCAN_SECONDS = max(300, int(os.getenv("MARKET_SCAN_SECONDS", "600")))
MARKET_SCAN_DEEP = 20
MARKET_SCAN_CACHE = None
SHORT_TERM_SCAN_CACHE = None
NOBITEX_BASE_URL = os.getenv("NOBITEX_BASE_URL", "https://apiv2.nobitex.ir").rstrip("/")
NOBITEX_QUOTE = "USDT"
NOBITEX_CANDLE_CACHE_SECONDS = max(20, int(os.getenv("NOBITEX_CANDLE_CACHE_SECONDS", "60")))
NOBITEX_MAX_CONCURRENCY = max(2, min(8, int(os.getenv("NOBITEX_MAX_CONCURRENCY", "4"))))

PAYMENT_CARD = os.getenv("PAYMENT_CARD", "ثبت نشده").strip()
SUPPORT_USERNAME = os.getenv("SUPPORT_USERNAME", "پشتیبان").strip()

GOLD18_URL = "https://www.tgju.org/profile/geram18"
XAU_TGJU_URL = "https://www.tgju.org/profile/ons"
GOLD18_PRICE_SELECTOR = os.getenv("GOLD18_PRICE_SELECTOR", "").strip()
XAU_PRICE_SELECTOR = os.getenv("XAU_PRICE_SELECTOR", "").strip()
GOLD18_SOURCE_UNIT = os.getenv("GOLD18_SOURCE_UNIT", "auto").strip().lower()
GOLD18_TOMAN_MIN = int(os.getenv("GOLD18_TOMAN_MIN", "15000000"))
GOLD18_TOMAN_MAX = int(os.getenv("GOLD18_TOMAN_MAX", "90000000"))
XAU_USD_MIN = float(os.getenv("XAU_USD_MIN", "500"))
XAU_USD_MAX = float(os.getenv("XAU_USD_MAX", "10000"))

PLANS = {"30": (30, 200000), "90": (90, 350000), "180": (180, 500000)}

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger("market_bot")
HTTP_SESSION = None
IRAN_TZ = ZoneInfo("Asia/Tehran")

# ═════════ CACHE ═════════
class LRUTTLCache:
    def __init__(self, maxsize=2000):
        self._data = OrderedDict(); self._max = max(64, int(maxsize))
    def get(self, key, ttl):
        item = self._data.get(key)
        if not item: return None
        ts, val = item
        if time.monotonic() - ts >= ttl:
            self._data.pop(key, None); return None
        self._data.move_to_end(key); return val
    def set(self, key, val):
        self._data[key] = (time.monotonic(), val); self._data.move_to_end(key)
        while len(self._data) > self._max: self._data.popitem(last=False)
    def pop(self, key, default=None): return self._data.pop(key, (None, default))[1]
    def clear(self): self._data.clear()
    def __len__(self): return len(self._data)

CACHE = LRUTTLCache(maxsize=int(os.getenv("CACHE_MAX_ENTRIES", "2000")))
PRICE_CACHE = LRUTTLCache(maxsize=int(os.getenv("PRICE_CACHE_MAX", "500")))
ANALYSIS_CACHE = LRUTTLCache(maxsize=int(os.getenv("ANALYSIS_CACHE_MAX", "300")))
NOBITEX_CANDLE_CACHE = LRUTTLCache(maxsize=int(os.getenv("NOBITEX_CANDLE_MAX", "600")))
GOLD18_CACHE = None
XAU_CACHE = None
_DB_PREPARED = False
_DB_PREPARE_LOCK = asyncio.Lock()
_NOBITEX_SEM = asyncio.Semaphore(NOBITEX_MAX_CONCURRENCY)

MAIN_MENU = [
    ["🪙 افزودن دارایی", "📋 واچ‌لیست"],
    ["💰 قیمت لحظه‌ای", "📊 تحلیل تکنیکال"],
    ["📡 سیگنال معاملاتی", "🤖 معاملات هوشمند"],
    ["🎁 تست رایگان", "💳 خرید اشتراک"],
    ["👤 وضعیت اشتراک", "🔔 هشدارهای هوشمند"],
    ["📈 عملکرد استراتژی", "📡 وضعیت API بازار"],
    ["📨 پشتیبانی", "ℹ️ راهنمای ربات"],
    ["👨‍💼 پنل مدیریت"],
]

COINS = {
    "BTC":"bitcoin","ETH":"ethereum","BNB":"binancecoin","SOL":"solana",
    "XRP":"ripple","DOGE":"dogecoin","ADA":"cardano","TRX":"tron",
    "AVAX":"avalanche-2","DOT":"polkadot","LINK":"chainlink",
    "MATIC":"matic-network","POL":"polygon-ecosystem-token","LTC":"litecoin",
    "BCH":"bitcoin-cash","ATOM":"cosmos","ETC":"ethereum-classic",
    "XLM":"stellar","UNI":"uniswap","NEAR":"near","APT":"aptos",
    "ARB":"arbitrum","OP":"optimism","FIL":"filecoin",
    "ICP":"internet-computer","HBAR":"hedera-hashgraph","SUI":"sui",
    "PEPE":"pepe","SHIB":"shiba-inu","TON":"the-open-network",
    "ZEC":"zcash","AAVE":"aave","ALGO":"algorand","VET":"vechain",
    "EOS":"eos","XMR":"monero","TAO":"bittensor","INJ":"injective-protocol",
    "SEI":"sei-network","RUNE":"thorchain","MKR":"maker","CRV":"curve-dao-token",
    "GRT":"the-graph","LDO":"lido-staked-ether","SAND":"the-sandbox",
    "MANA":"decentraland","AXS":"axie-infinity","FTM":"fantom",
    "KAS":"kaspa","WIF":"dogwifcoin","BONK":"bonk","FLOKI":"floki",
}

# ═════════ DATABASE ═════════
def _db_has_tables(path):
    try:
        con = sqlite3.connect(str(path), timeout=10)
        names = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        check = con.execute("PRAGMA integrity_check").fetchone(); con.close()
        return "users" in names and "subscriptions" in names and bool(check and check[0] == "ok")
    except Exception: return False

def _db_user_count(path):
    try:
        con = sqlite3.connect(str(path), timeout=10)
        row = con.execute("SELECT COUNT(*) FROM users").fetchone(); con.close()
        return int(row[0]) if row else 0
    except Exception: return 0

def _backup_files():
    try:
        return sorted(Path(BACKUP_DIR).glob("crypto_bot_*.db"), key=lambda x: x.stat().st_mtime, reverse=True)
    except Exception: return []

def _restore_latest_backup(target):
    for src in _backup_files():
        try:
            if not _db_has_tables(src) or _db_user_count(src) <= 0:
                log.warning("Skipping invalid or empty backup: %s", src); continue
            tmp = target.with_suffix(target.suffix + ".restore.tmp")
            shutil.copy2(src, tmp)
            for sidecar in (Path(str(target)+"-wal"), Path(str(target)+"-shm")):
                try: sidecar.unlink()
                except Exception: pass
            os.replace(tmp, target)
            log.warning("DATABASE RESTORED FROM BACKUP: %s -> %s", src, target)
            return True
        except Exception as e: log.error("Backup restore failed %s: %s", src, e)
    return False

def _prepare_persistent_db():
    global _DB_PREPARED
    if _DB_PREPARED: return
    target = Path(DB_PATH); target.parent.mkdir(parents=True, exist_ok=True)
    Path(BACKUP_DIR).mkdir(parents=True, exist_ok=True)
    if target.exists() and _db_has_tables(target):
        users = _db_user_count(target)
        if users > 0: _DB_PREPARED = True; return
        if AUTO_RESTORE_BACKUP and _restore_latest_backup(target):
            _DB_PREPARED = True; return
    recovery_candidates = [
        Path("/app/crypto_bot.db"), Path("/app/data/crypto_bot.db"),
        Path("/app/crypto_bot_old.db"), Path("/app/data/crypto_bot_old.db"),
        Path("/app/subscriptions.db"), Path("/app/data/subscriptions.db"),
        Path("/app/zec_bot.db"), Path("/app/data/zec_bot.db"),
        Path("crypto_bot.db"), Path("subscriptions.db"), Path("zec_bot.db"),
    ]
    for raw in os.getenv("LEGACY_DB_PATHS", "").split(","):
        raw = raw.strip()
        if raw: recovery_candidates.append(Path(raw))
    seen = set()
    for src in recovery_candidates:
        try:
            src = src.resolve(); target_resolved = target.resolve()
            if src in seen or src == target_resolved: continue
            seen.add(src)
            if not src.exists() or not _db_has_tables(src): continue
            users = _db_user_count(src)
            if users <= 0: continue
            tmp = target.with_suffix(target.suffix + ".migrate.tmp")
            shutil.copy2(src, tmp); os.replace(tmp, target)
            log.warning("RECOVERED USER DATABASE: %s -> %s | users=%s", src, target, users)
            _DB_PREPARED = True; return
        except Exception as e: log.warning("Legacy database recovery failed %s: %s", src, e)
    if AUTO_RESTORE_BACKUP: _restore_latest_backup(target)
    _DB_PREPARED = True

def db():
    _prepare_persistent_db()
    Path(DB_PATH).parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(DB_PATH, timeout=30)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA synchronous=NORMAL")
    con.execute("PRAGMA busy_timeout=30000")
    con.execute("PRAGMA foreign_keys=ON")
    return con

def ensure_column(con, table, column, definition):
    cols = {r[1] for r in con.execute(f"PRAGMA table_info({table})")}
    if column not in cols: con.execute(f"ALTER TABLE {table} ADD COLUMN {column} {definition}")

def backup_database(reason="scheduled"):
    source = Path(DB_PATH)
    if not source.exists() or not _db_has_tables(source): return None
    Path(BACKUP_DIR).mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    final = Path(BACKUP_DIR) / f"crypto_bot_{stamp}_{reason}.db"
    tmp = Path(BACKUP_DIR) / f".crypto_bot_{stamp}_{reason}.tmp.db"
    src = dst = None
    try:
        src = sqlite3.connect(str(source), timeout=30); dst = sqlite3.connect(str(tmp), timeout=30)
        with dst: src.backup(dst)
        dst.close(); dst = None; src.close(); src = None
        os.replace(tmp, final)
        for old in _backup_files()[BACKUP_RETENTION:]:
            try: old.unlink()
            except Exception: pass
        return str(final)
    except Exception as e:
        log.error("Database backup failed: %s", e)
        for con in (src, dst):
            try:
                if con: con.close()
            except Exception: pass
        try: tmp.unlink(missing_ok=True)
        except Exception: pass
        return None

def database_diagnostics():
    try:
        p = Path(DB_PATH); size = p.stat().st_size if p.exists() else 0
        backups = _backup_files()
        return {"path":str(p),"exists":p.exists(),"size":size,
                "persistent_path":str(p).startswith("/data/"),
                "users":_db_user_count(p) if p.exists() else 0,
                "backup_count":len(backups),"latest_backup":backups[0].name if backups else "-"}
    except Exception:
        return {"path":str(DB_PATH),"exists":False,"size":0,"persistent_path":False,
                "users":0,"backup_count":0,"latest_backup":"-"}

def _preflight_legacy_schema():
    path = Path(DB_PATH)
    if not path.exists(): return
    try:
        con = sqlite3.connect(str(path), timeout=30)
        con.row_factory = sqlite3.Row; con.execute("PRAGMA busy_timeout=30000")
        tables = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if "subscriptions" in tables:
            cols = {r[1] for r in con.execute("PRAGMA table_info(subscriptions)")}
            if "end_at" not in cols:
                con.execute("ALTER TABLE subscriptions ADD COLUMN end_at TEXT")
                if "end_date" in cols: con.execute("UPDATE subscriptions SET end_at=end_date WHERE end_at IS NULL OR end_at=''")
                elif "expires_at" in cols: con.execute("UPDATE subscriptions SET end_at=expires_at WHERE end_at IS NULL OR end_at=''")
                elif "expiry" in cols: con.execute("UPDATE subscriptions SET end_at=expiry WHERE end_at IS NULL OR end_at=''")
            if "status" in cols:
                con.execute("UPDATE subscriptions SET status='expired' WHERE (end_at IS NULL OR end_at='') AND status='active'")
        if "watchlist" in tables:
            cols = {r[1] for r in con.execute("PRAGMA table_info(watchlist)")}
            if "asset_key" in cols: con.execute("UPDATE watchlist SET asset_key=upper(symbol) WHERE asset_key IS NULL OR asset_key=''")
        con.commit(); con.close()
    except Exception: log.exception("Legacy schema preflight failed")

def init_db():
    _preflight_legacy_schema()
    try:
        live = Path(DB_PATH)
        if live.exists() and _db_has_tables(live) and _db_user_count(live) > 0:
            backup_database("pre_migration")
    except Exception: log.exception("pre-migration backup")
    with db() as c:
        c.executescript("""
        CREATE TABLE IF NOT EXISTS app_meta(key TEXT PRIMARY KEY,value TEXT);
        CREATE TABLE IF NOT EXISTS users(user_id INTEGER PRIMARY KEY,username TEXT,first_name TEXT,
            created_at TEXT NOT NULL,last_seen TEXT NOT NULL,blocked INTEGER NOT NULL DEFAULT 0);
        CREATE TABLE IF NOT EXISTS subscriptions(id INTEGER PRIMARY KEY AUTOINCREMENT,user_id INTEGER NOT NULL,
            plan TEXT NOT NULL,days INTEGER NOT NULL,amount INTEGER NOT NULL,start_at TEXT NOT NULL,end_at TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'active',source TEXT DEFAULT 'manual',
            payment_request_id INTEGER,created_at TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS payment_requests(id INTEGER PRIMARY KEY AUTOINCREMENT,user_id INTEGER NOT NULL,
            plan TEXT NOT NULL,days INTEGER NOT NULL,amount INTEGER NOT NULL,receipt_file_id TEXT,
            status TEXT NOT NULL DEFAULT 'pending',created_at TEXT NOT NULL,reviewed_at TEXT,reviewed_by INTEGER);
        CREATE TABLE IF NOT EXISTS watchlist(user_id INTEGER NOT NULL,symbol TEXT NOT NULL,
            asset_type TEXT NOT NULL,created_at TEXT NOT NULL,asset_key TEXT DEFAULT '',
            PRIMARY KEY(user_id,symbol,asset_type));
        CREATE TABLE IF NOT EXISTS alert_preferences(user_id INTEGER PRIMARY KEY,
            enabled INTEGER NOT NULL DEFAULT 1,interval_seconds INTEGER NOT NULL DEFAULT 300,last_check_at TEXT);
        CREATE TABLE IF NOT EXISTS alert_events(id INTEGER PRIMARY KEY AUTOINCREMENT,user_id INTEGER NOT NULL,
            symbol TEXT NOT NULL,signal_key TEXT NOT NULL,message TEXT NOT NULL,created_at TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS market_history(id INTEGER PRIMARY KEY AUTOINCREMENT,symbol TEXT NOT NULL,
            asset_type TEXT NOT NULL,price REAL NOT NULL,created_at TEXT NOT NULL);
        CREATE INDEX IF NOT EXISTS idx_market_history_asset ON market_history(symbol,asset_type,created_at);
        CREATE TABLE IF NOT EXISTS signal_state(symbol TEXT PRIMARY KEY,candidate TEXT NOT NULL,
            confirmations INTEGER NOT NULL DEFAULT 0,last_candidate_at TEXT,last_price REAL,updated_at TEXT NOT NULL);
        CREATE INDEX IF NOT EXISTS idx_signal_state_candidate ON signal_state(candidate,confirmations);
        CREATE TABLE IF NOT EXISTS market_alert_state(symbol TEXT PRIMARY KEY,candidate TEXT NOT NULL,
            confirmations INTEGER NOT NULL DEFAULT 0,last_observation_key TEXT,last_price REAL,updated_at TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS smart_positions(id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER NOT NULL,symbol TEXT NOT NULL,status TEXT NOT NULL DEFAULT 'OPEN',
            entry REAL NOT NULL,stop REAL NOT NULL,target1 REAL NOT NULL,target2 REAL NOT NULL,
            opened_at TEXT NOT NULL,last_price REAL NOT NULL,peak_price REAL NOT NULL,
            signal_score REAL NOT NULL DEFAULT 0,buy_notified INTEGER NOT NULL DEFAULT 0,
            exit_price REAL,exit_reason TEXT,pnl_pct REAL,closed_at TEXT);
        CREATE INDEX IF NOT EXISTS idx_smart_positions_user_status ON smart_positions(user_id,status,opened_at);
        CREATE UNIQUE INDEX IF NOT EXISTS idx_smart_one_open_user_symbol ON smart_positions(user_id,symbol) WHERE status='OPEN';
        CREATE TABLE IF NOT EXISTS support_messages(id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER NOT NULL,admin_id INTEGER,direction TEXT NOT NULL,message TEXT,
            telegram_message_id INTEGER,status TEXT NOT NULL DEFAULT 'open',created_at TEXT NOT NULL,replied_at TEXT);
        """)
        ensure_column(c, "users", "username", "TEXT")
        ensure_column(c, "users", "first_name", "TEXT")
        ensure_column(c, "users", "created_at", "TEXT")
        ensure_column(c, "users", "blocked", "INTEGER NOT NULL DEFAULT 0")
        ensure_column(c, "users", "last_seen", "TEXT")
        ensure_column(c, "payment_requests", "reviewed_at", "TEXT")
        ensure_column(c, "payment_requests", "reviewed_by", "INTEGER")
        ensure_column(c, "subscriptions", "source", "TEXT")
        ensure_column(c, "subscriptions", "payment_request_id", "INTEGER")
        ensure_column(c, "watchlist", "asset_key", "TEXT DEFAULT ''")
        ensure_column(c, "alert_preferences", "smart_enabled", "INTEGER NOT NULL DEFAULT 1")
        c.execute("UPDATE watchlist SET asset_key=upper(symbol) WHERE asset_key IS NULL OR asset_key=''")
        ensure_column(c, "alert_events", "signal_key", "TEXT DEFAULT ''")
        ensure_column(c, "market_alert_state", "cycle_id", "TEXT")
        ensure_column(c, "support_messages", "replied_at", "TEXT")
        c.execute("CREATE INDEX IF NOT EXISTS idx_sub_user_end ON subscriptions(user_id,end_at)")
        c.execute("CREATE INDEX IF NOT EXISTS idx_pay_status ON payment_requests(status)")
        c.execute("CREATE INDEX IF NOT EXISTS idx_watch_asset ON watchlist(asset_type,symbol)")
        c.execute("CREATE INDEX IF NOT EXISTS idx_alert_events ON alert_events(user_id,symbol,created_at)")
        c.execute("CREATE INDEX IF NOT EXISTS idx_alert_events_user_date ON alert_events(user_id,created_at)")
        c.execute("INSERT OR REPLACE INTO app_meta(key,value) VALUES('schema_version','15')")
        c.execute("INSERT OR REPLACE INTO app_meta(key,value) VALUES('db_path',?)", (DB_PATH,))

def now_iso(): return datetime.now(timezone.utc).isoformat()

def ensure_user(user):
    if not user: return
    n = now_iso()
    with db() as c:
        c.execute("""INSERT INTO users(user_id,username,first_name,created_at,last_seen) VALUES(?,?,?,?,?)
            ON CONFLICT(user_id) DO UPDATE SET username=excluded.username,first_name=excluded.first_name,last_seen=excluded.last_seen""",
            (user.id, user.username or "", user.first_name or "", n, n))
        c.execute("INSERT OR IGNORE INTO alert_preferences(user_id,enabled,interval_seconds) VALUES(?,?,?)",
            (user.id, 1, ALERT_INTERVAL_SECONDS))

def is_admin(uid): return uid in ADMIN_IDS

def is_blocked(uid):
    with db() as c:
        r = c.execute("SELECT blocked FROM users WHERE user_id=?", (uid,)).fetchone()
        return bool(r and r["blocked"])

def active_subscription(uid):
    n = now_iso()
    with db() as c:
        c.execute("UPDATE subscriptions SET status='expired' WHERE user_id=? AND status='active' AND end_at<=?", (uid, n))
        return c.execute("SELECT * FROM subscriptions WHERE user_id=? AND status='active' AND end_at>? ORDER BY end_at DESC LIMIT 1", (uid, n)).fetchone()

TRIAL_DAYS = 5
TRIAL_PLAN = "TRIAL5"
TRIAL_ENABLED = os.getenv("TRIAL_ENABLED", "true").strip().lower() not in {"0","false","no","off"}

def _csv_env(name):
    return [p.strip() for p in re.split(r"[,\n;]+", os.getenv(name, "")) if p.strip()]

TRIAL_CHANNELS = _csv_env("TRIAL_CHANNELS")
TRIAL_CHANNEL_LINKS = _csv_env("TRIAL_CHANNEL_LINKS")

def trial_channel_rows():
    rows = []
    for i, channel in enumerate(TRIAL_CHANNELS):
        link = TRIAL_CHANNEL_LINKS[i] if i < len(TRIAL_CHANNEL_LINKS) else ""
        if not link and channel.startswith("@"): link = "https://t.me/" + channel[1:]
        label = channel if channel.startswith("@") else f"کانال {i + 1}"
        rows.append({"chat": channel, "link": link, "label": label})
    return rows

def has_used_trial(uid):
    with db() as c:
        return c.execute("SELECT 1 FROM subscriptions WHERE user_id=? AND source='trial' LIMIT 1", (uid,)).fetchone() is not None

def start_free_trial(uid):
    now = datetime.now(timezone.utc); end = now + timedelta(days=TRIAL_DAYS)
    with db() as c:
        c.execute("BEGIN IMMEDIATE")
        if c.execute("SELECT 1 FROM subscriptions WHERE user_id=? AND source='trial' LIMIT 1", (uid,)).fetchone():
            return False, "used"
        if c.execute("SELECT 1 FROM subscriptions WHERE user_id=? AND status='active' AND end_at>? LIMIT 1", (uid, now.isoformat())).fetchone():
            return False, "active"
        c.execute("""INSERT INTO subscriptions(user_id,plan,days,amount,start_at,end_at,status,source,payment_request_id,created_at)
            VALUES(?,?,?,?,?,?,?,?,?,?)""", (uid, TRIAL_PLAN, TRIAL_DAYS, 0, now.isoformat(), end.isoformat(), "active", "trial", None, now.isoformat()))
    try: asyncio.create_task(asyncio.to_thread(backup_database, "free_trial"))
    except Exception: log.exception("free trial backup schedule")
    return True, end.isoformat()

def has_analysis_access(uid):
    return is_admin(uid) or active_subscription(uid) is not None

def has_paid_subscription(uid):
    if is_admin(uid): return True
    sub = active_subscription(uid)
    return bool(sub and sub["source"] != "trial" and sub["plan"] != TRIAL_PLAN)

def add_subscription(uid, plan, payment_request_id=None, source="manual"):
    if plan not in PLANS: return False
    days, amount = PLANS[plan]
    old = active_subscription(uid); start = datetime.now(timezone.utc)
    if old:
        try:
            old_end = datetime.fromisoformat(old["end_at"])
            if old_end > start: start = old_end
        except Exception: pass
    end = start + timedelta(days=days)
    with db() as c:
        c.execute("UPDATE subscriptions SET status='expired' WHERE user_id=? AND status='active' AND end_at<=?", (uid, now_iso()))
        c.execute("""INSERT INTO subscriptions(user_id,plan,days,amount,start_at,end_at,status,source,payment_request_id,created_at)
            VALUES(?,?,?,?,?,?,?,?,?,?)""", (uid, plan, days, amount, start.isoformat(), end.isoformat(), "active", source, payment_request_id, now_iso()))
    try: asyncio.create_task(asyncio.to_thread(backup_database, "subscription"))
    except Exception: log.exception("subscription backup schedule")
    return True

def format_dt(v):
    try: return datetime.fromisoformat(v).astimezone(IRAN_TZ).strftime("%Y/%m/%d %H:%M")
    except Exception: return str(v)

# ═════════ HTTP ═════════
async def get_session():
    global HTTP_SESSION
    if HTTP_SESSION is None or HTTP_SESSION.closed:
        HTTP_SESSION = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=HTTP_TIMEOUT),
            connector=aiohttp.TCPConnector(limit=30, ttl_dns_cache=300),
            headers={"User-Agent": "Mozilla/5.0 (Linux; Android 10) AppleWebKit/537.36 Chrome/120.0 Mobile Safari/537.36"})
    return HTTP_SESSION

def cache_key(url, params): return (url, tuple(sorted((params or {}).items())))

async def http_json(url, params=None, ttl=None, retries=2):
    key = cache_key(url, params); ttl = CACHE_SECONDS if ttl is None else ttl
    cached = CACHE.get(key, ttl)
    if cached is not None: return cached
    session = await get_session()
    for attempt in range(retries):
        try:
            async with session.get(url, params=params) as r:
                if r.status == 200:
                    data = await r.json(content_type=None); CACHE.set(key, data); return data
                if r.status == 429:
                    ra = r.headers.get("Retry-After")
                    wait = float(ra) if ra and str(ra).replace(".","",1).isdigit() else 5.0
                    await asyncio.sleep(min(60.0, wait)); continue
                log.warning("HTTP %s %s", r.status, url)
        except Exception as e: log.warning("HTTP error %s: %s", url, e)
        if attempt + 1 < retries: await asyncio.sleep(0.6 * (attempt + 1))
    return None

async def http_text(url, ttl=None):
    key = ("TEXT", url); ttl = CACHE_SECONDS if ttl is None else ttl
    cached = CACHE.get(key, ttl)
    if cached is not None: return cached
    try:
        session = await get_session()
        async with session.get(url) as r:
            if r.status == 200:
                text = await r.text(); CACHE.set(key, text); return text
            log.warning("HTTP text %s: %s", r.status, url)
    except Exception as e: log.warning("HTTP text error: %s", e)
    return None

# ═════════ ASSET HELPERS ═════════
def norm_symbol(value):
    value = (value or "").strip().upper()
    value = value.translate(str.maketrans("۰۱۲۳۴۵۶۷۸۹٠١٢٣٤٥٦٧٨٩","01234567890123456789"))
    value = value.replace(" ","").replace("‌","").replace("_","").replace("\\","/")
    if "/" in value:
        left, right = value.split("/", 1)
        if right in {"USDT","USDC","USD","BTC","ETH"}: value = left
    elif "-" in value:
        left, right = value.rsplit("-", 1)
        if right in {"USDT","USDC","USD","BTC","ETH"}: value = left
    aliases = {"GOLD":"XAU","GOLDUSD":"XAU","XAUUSD":"XAU","XAU/USD":"XAU","XAU/USDT":"XAU",
               "XAUUSDT":"XAU","طلا":"XAU","طلایجهانی":"XAU",
               "GERAM18":"GOLD18","GERAM18K":"GOLD18","18K":"GOLD18","GOLD18K":"GOLD18",
               "IRANGOLD":"GOLD18","طلای18":"GOLD18","طلای۱۸":"GOLD18","طلای18عیار":"GOLD18",
               "طلای۱۸عیار":"GOLD18","طلایداخلی":"GOLD18"}
    if value in aliases: return aliases[value]
    for suffix in ("USDT","USDC","USD"):
        if value.endswith(suffix) and len(value) > len(suffix):
            base = value[:-len(suffix)].replace("/","").replace("-","")
            if base.isalnum(): return base
    return value

def asset_type(symbol):
    s = norm_symbol(symbol)
    return "gold" if s == "XAU" else "gold18" if s == "GOLD18" else "crypto"

async def crypto_search(query):
    raw = (query or "").strip()
    if not raw: return []
    direct = norm_symbol(raw)
    rows = await market_universe()
    matches = [x for x in rows if x.get("symbol", "").casefold() == direct.casefold()]
    if not matches:
        matches = [x for x in rows if str(x.get("name","")).casefold() == raw.casefold()]
    return [(x["symbol"], x["market_symbol"], x.get("name", x["symbol"])) for x in matches[:20]]

async def crypto_data(symbol, coin_id=None):
    s = norm_symbol(symbol)
    df = await nobitex_candles(s, "1H", 500)
    if df is None or len(df) < 50: return None
    return s, df["close"].astype(float).reset_index(drop=True), df["volume"].astype(float).reset_index(drop=True)

async def market_universe():
    global MARKET_SCAN_CACHE
    now = time.monotonic()
    if MARKET_SCAN_CACHE and now - MARKET_SCAN_CACHE[0] < MARKET_SCAN_SECONDS: return MARKET_SCAN_CACHE[1]
    data = await http_json(f"{NOBITEX_BASE_URL}/market/stats", {"dstCurrency":"usdt"}, ttl=MARKET_SCAN_SECONDS, retries=2)
    stats = (data or {}).get("stats") or {}
    rows = []
    for key, item in stats.items():
        if not isinstance(item, dict) or "-" not in key or item.get("isClosed") is True: continue
        base, quote = key.lower().split("-", 1)
        if quote != "usdt": continue
        sym = base.upper()
        if not sym or sym in {"USDT","USDC","DAI","TUSD","FDUSD","USDE"}: continue
        raw_price = _safe_float(item.get("latest") or item.get("dayClose"))
        quote_volume = _safe_float(item.get("volumeDst"))
        if raw_price <= 0 or quote_volume <= 0: continue
        rows.append({"id":f"{sym.lower()}-{quote}","symbol":sym,"name":sym,"market_symbol":f"{sym}{NOBITEX_QUOTE}",
            "current_price":raw_price,"total_volume":quote_volume,"volume_24h_usdt":quote_volume,
            "volume_src":_safe_float(item.get("volumeSrc")),"market_cap":0.0,"market_cap_rank":0,
            "liquidity_score":0.0,"price_change_percentage_1h_in_currency":None,
            "price_change_percentage_24h_in_currency":_safe_float(item.get("dayChange")),
            "price_change_percentage_7d_in_currency":None,"price_change_percentage_14d_in_currency":None,
            "price_change_percentage_30d_in_currency":None,"price_change_percentage_200d_in_currency":None,
            "price_change_percentage_1y_in_currency":None,"ath_change_percentage":None,"atl_change_percentage":None,
            "day_high":_safe_float(item.get("dayHigh")),"day_low":_safe_float(item.get("dayLow")),
            "day_open":_safe_float(item.get("dayOpen")),"source":"Nobitex"})
    rows.sort(key=lambda x: x["total_volume"], reverse=True)
    unique, seen = [], set()
    for row in rows:
        if row["symbol"] in seen: continue
        seen.add(row["symbol"]); unique.append(row)
    unique.sort(key=lambda x: x["total_volume"], reverse=True)
    total_markets = len(unique)
    for rank, row in enumerate(unique, 1):
        row["market_cap_rank"] = 0; row["liquidity_rank"] = rank
        row["liquidity_score"] = (1.0 - (rank - 1) / max(1, total_markets - 1)) if total_markets else 0.0
    candidates = unique[:25]
    sem = asyncio.Semaphore(4)
    async def enrich(row):
        async with sem:
            try:
                h1, d1 = await asyncio.gather(nobitex_candles(row["symbol"],"1H",168),
                    nobitex_candles(row["symbol"],"1D",250))
                if h1 is not None and len(h1) >= 2:
                    hc = h1.close.astype(float)
                    row["price_change_percentage_1h_in_currency"] = (float(hc.iloc[-1]) / float(hc.iloc[-2]) - 1) * 100
                    row["current_price"] = float(hc.iloc[-1])
                    row["sparkline_in_7d"] = {"price": hc.tail(168).tolist()}
                    hourly_returns = hc.pct_change().dropna() * 100
                    row["realized_volatility_1h"] = float(hourly_returns.tail(168).std()) if len(hourly_returns) >= 24 else 0.0
                if d1 is not None and len(d1) >= 2:
                    c = d1.close.astype(float)
                    for days, field in ((7,"price_change_percentage_7d_in_currency"),
                                        (14,"price_change_percentage_14d_in_currency"),
                                        (30,"price_change_percentage_30d_in_currency"),
                                        (200,"price_change_percentage_200d_in_currency")):
                        if len(c) > days: row[field] = (float(c.iloc[-1]) / float(c.iloc[-days-1]) - 1) * 100
                    peak = float(d1.high.max()) if len(d1) else 0
                    if peak > 0: row["drawdown_250d_pct"] = (float(c.iloc[-1]) / peak - 1) * 100
            except Exception as exc: log.warning("Nobitex market enrichment failed %s: %s", row["symbol"], exc)
    await asyncio.gather(*(enrich(row) for row in candidates), return_exceptions=True)
    MARKET_SCAN_CACHE = (now, unique)
    log.info("NOBITEX MARKET SCAN quote=USDT markets=%s enriched=%s", len(unique), len(candidates))
    return unique

def _clamp(v, lo=0, hi=100): return max(lo, min(hi, float(v)))

def _safe_float(v, default=0.0):
    try:
        x = float(v); return default if pd.isna(x) else x
    except Exception: return default

def _market_growth_score(x, ta=None):
    p = _safe_float(x.get("current_price"))
    if p <= 0: return None
    if x.get("price_change_percentage_1h_in_currency") is None or x.get("price_change_percentage_7d_in_currency") is None:
        return None
    ch1 = _safe_float(x.get("price_change_percentage_1h_in_currency"))
    ch24 = _safe_float(x.get("price_change_percentage_24h_in_currency"))
    ch7 = _safe_float(x.get("price_change_percentage_7d_in_currency"))
    ch14 = _safe_float(x.get("price_change_percentage_14d_in_currency"))
    ch30 = _safe_float(x.get("price_change_percentage_30d_in_currency"))
    vol = _safe_float(x.get("total_volume"))
    if vol <= 0: return None
    score = 50.0
    score += _clamp(ch1 * 2.0, -8, 8) + _clamp(ch24 * 0.65, -10, 10)
    score += _clamp(ch7 * 0.40, -8, 8) + _clamp(ch14 * 0.20, -5, 5) + _clamp(ch30 * 0.12, -5, 5)
    liquidity = _clamp(_safe_float(x.get("liquidity_score"), 0.0), 0.0, 1.0)
    score += _clamp((liquidity - 0.5) * 8.0, -4, 4)
    if ch24 > 6: score -= 10
    if ch24 > 12: score -= 10
    if ch7 > 18: score -= 10
    if ch7 > 30: score -= 10
    if ch24 < -20 and ch7 < -20: score -= 8
    if ta:
        if ta.get("late_move_risk") or _safe_float(ta.get("ema21_distance_atr"), 99) > 1.50: score -= 22
        score += _clamp((ta.get("strength",50)-50)*0.18, -8, 8)
        if ta.get("trend") in ("BULLISH","BULLISH_WEAK"): score += 5
        if ta.get("rsi",50) > 75: score -= 5
        elif 52 <= ta.get("rsi",50) <= 68: score += 4
        if ta.get("macd_hist",0) > 0: score += 4
        if ta.get("adx",0) >= 20: score += 3
    return _clamp(score, 0, 100)

def _growth_probability(score, x):
    liquidity = _clamp(_safe_float(x.get("liquidity_score"), 0.0), 0.0, 1.0)
    return _clamp(50 + (score - 50) * 0.75 + (liquidity - 0.5) * 10.0, 5, 95)

async def growth_scan():
    rows = await market_universe()
    if not rows: return []
    rough = []
    for x in rows:
        score = _market_growth_score(x)
        if score is None: continue
        rough.append((score, x))
    rough.sort(key=lambda z: z[0], reverse=True)
    top = rough[:MARKET_SCAN_DEEP]
    async def deep(x):
        try: return x, await professional_crypto_analysis(norm_symbol(x.get("symbol") or ""))
        except Exception: return x, None
    results = await asyncio.gather(*(deep(x) for _, x in top), return_exceptions=True)
    out = []
    for item in results:
        if isinstance(item, Exception): continue
        x, ta = item
        if not ta: continue
        if (ta.get("late_move_risk") or _safe_float(ta.get("ema21_distance_atr"),99) > 1.50
                or _safe_float(ta.get("rsi"),50) >= 72
                or _safe_float(x.get("price_change_percentage_24h_in_currency")) > 8
                or _safe_float(x.get("price_change_percentage_7d_in_currency")) > 22): continue
        score = _market_growth_score(x, ta) or 50.0
        out.append({"id":x.get("id"),"symbol":norm_symbol(x.get("symbol") or ""),
            "name":x.get("name") or norm_symbol(x.get("symbol") or ""),
            "price":float(x.get("current_price") or 0),"rank":int(x.get("market_cap_rank") or 0),
            "mcap":float(x.get("market_cap") or 0),"volume":float(x.get("total_volume") or 0),
            "ch24":float(x.get("price_change_percentage_24h_in_currency") or 0),
            "ch7":float(x.get("price_change_percentage_7d_in_currency") or 0),
            "ch30":float(x.get("price_change_percentage_30d_in_currency") or 0),
            "growth_score":score,"probability":_growth_probability(score, x),
            "strength":_safe_float(ta.get("strength", score)),
            "trend":ta.get("trend") or "MARKET","rsi":_safe_float(ta.get("rsi"), 0)})
    out.sort(key=lambda z: z["growth_score"], reverse=True)
    return out[:MARKET_SCAN_TOP]

# ═════════ TGJU parsing ═════════
def digits_to_latin(s):
    return (s or "").translate(str.maketrans("۰۱۲۳۴۵۶۷۸۹٠١٢٣٤٥٦٧٨٩","01234567890123456789"))

def _numbers_with_positions(text, allow_decimal=False):
    raw = digits_to_latin(text or "").replace("٬",",").replace("\u00a0"," ")
    out = []
    pattern = (r"(?<![\d.,])(\d{1,3}(?:[,\s]\d{3})+(?:\.\d{1,6})?|\d{1,6}\.\d{1,6}|\d{5,12})(?![\d.,])"
               if allow_decimal else r"(?<!\d)(\d{1,3}(?:[,\s]\d{3})+|\d{5,12})(?!\d)")
    for m in re.finditer(pattern, raw):
        try: out.append((m.start(), float(m.group(1).replace(",","").replace(" ",""))))
        except Exception: pass
    return out

def _unit_factor_strict(text, forced_unit="auto"):
    t = digits_to_latin(text or "").replace(" ","").lower()
    if forced_unit in ("toman","تومان"): return 1.0, "toman"
    if forced_unit in ("rial","ریال"): return 0.1, "rial"
    if "تومان" in t: return 1.0, "toman"
    if "ریال" in t: return 0.1, "rial"
    return None, None

def _context(tag, levels=4, limit=5000):
    parts = []; node = tag
    for _ in range(levels):
        if node is None: break
        text = node.get_text(" ", strip=True)
        if text: parts.append(text)
        node = node.parent
    return " ".join(dict.fromkeys(parts))[:limit]

def _score_gold18_node(tag):
    attrs = " ".join(f"{k}={v}" for k, v in tag.attrs.items()).lower()
    text = tag.get_text(" ", strip=True); low = text.lower(); score = 0
    if "geram18" in attrs: score += 300
    if "geram18" in low.replace(" ",""): score += 250
    if "geram" in attrs and "18" in attrs: score += 180
    for word in ("طلای 18 عیار","طلای ۱۸ عیار","گرم طلای 18","گرم طلای ۱۸"):
        if word in text: score += 160
    for word in ("قیمت","نرخ","آخرین","ارزش","price","value","current"):
        if word in low: score += 12
    if "ریال" in text or "تومان" in text: score += 30
    if len(text) > 1500: score -= 150
    if len(text) > 5000: score -= 300
    return score

def find_gold18_value(html):
    if not html: return None
    soup = BeautifulSoup(html, "html.parser")
    candidates = []
    def consider(raw, ctx, score=0):
        try: raw = float(raw)
        except Exception: return
        factor, unit = _unit_factor_strict(ctx, GOLD18_SOURCE_UNIT)
        if factor is None and GOLD18_SOURCE_UNIT == "auto":
            if 150_000_000 <= raw <= 900_000_000: factor = 0.1; unit = "rial"
            elif GOLD18_TOMAN_MIN <= raw <= GOLD18_TOMAN_MAX: factor = 1.0; unit = "toman"
            else: return
        if factor is None: return
        toman = raw * factor
        if not (GOLD18_TOMAN_MIN <= toman <= GOLD18_TOMAN_MAX):
            if unit == "rial" and GOLD18_TOMAN_MIN <= raw <= GOLD18_TOMAN_MAX:
                candidates.append((score - 50, raw, "toman", raw))
            return
        candidates.append((score, toman, unit, raw))
    if GOLD18_PRICE_SELECTOR:
        try:
            for tag in soup.select(GOLD18_PRICE_SELECTOR):
                text = _context(tag, levels=5, limit=6000)
                for _, raw in _numbers_with_positions(tag.get_text(" ", strip=True)): consider(raw, text, 1000)
        except Exception as e: log.warning("Invalid GOLD18 selector: %s", e)
    for selector in ['[data-symbol="geram18"]','[data-profile="geram18"]','[data-code="geram18"]',
                     '[data-item="geram18"]','#geram18','.geram18','[id*="geram18"]',
                     '[class*="geram18"]','[data-field*="geram18"]','[data-symbol*="geram18"]']:
        try: nodes = soup.select(selector)
        except Exception: nodes = []
        for tag in nodes:
            ctx = _context(tag, levels=6, limit=8000)
            for _, raw in _numbers_with_positions(tag.get_text(" ", strip=True)):
                consider(raw, ctx, 900 + _score_gold18_node(tag))
    keywords = ("geram18","گرم طلای 18","گرم طلای ۱۸","طلای 18 عیار","طلای ۱۸ عیار","طلای18","طلای۱۸")
    for tag in soup.find_all(["tr","li","article","section","td","div"]):
        text = tag.get_text(" ", strip=True)
        if len(text) > 1200: continue
        compact = text.lower().replace(" ","")
        if not any(k.lower().replace(" ","") in compact for k in keywords): continue
        for _, raw in _numbers_with_positions(text): consider(raw, text, 500 + _score_gold18_node(tag))
    raw_html = digits_to_latin(html)
    for m in re.finditer(r"geram18", raw_html, flags=re.I):
        lo = max(0, m.start() - 2500); hi = min(len(raw_html), m.end() + 5000)
        chunk = raw_html[lo:hi]
        for _, raw in _numbers_with_positions(chunk): consider(raw, chunk, 700)
    if not candidates: return None
    candidates.sort(key=lambda x: (x[0], 1 if 20_000_000 <= x[1] <= 60_000_000 else 0), reverse=True)
    best_conf, best_val = candidates[0][0], candidates[0][1]
    if best_conf < 400: log.warning("GOLD18 parse confidence too low (%s); rejecting", best_conf); return None
    close_vals = [v for c, v, *_ in candidates if c >= 300]
    if close_vals:
        close_vals.sort(); median = close_vals[len(close_vals)//2]
        if abs(best_val - median) / max(median, 1) > 0.03: return None
    return float(best_val)

def find_xau_value(html):
    if not html: return None
    soup = BeautifulSoup(html, "html.parser")
    def is_xau_context(ctx):
        low = (ctx or "").lower()
        has_gold = ("انس" in ctx or "اونس" in ctx or "ounce" in low or "xau" in low)
        has_usd = ("دلار" in ctx or "usd" in low or "$" in ctx)
        for noise in ("نقره","silver","پلاتین","platinum","پالادیوم","palladium"):
            if noise in low: return False
        return has_gold and has_usd
    candidates = []
    for selector in ['[data-symbol="ons"]','[data-profile="ons"]','[data-code="ons"]','[data-item="ons"]',
                     '[data-symbol="xauusd"]','[data-code="xauusd"]','#ons','#xauusd','.ons-price','.xauusd-price']:
        try: nodes = soup.select(selector)
        except Exception: continue
        for tag in nodes:
            ctx = _context(tag, levels=4, limit=2000)
            if not is_xau_context(ctx): continue
            for _, v in _numbers_with_positions(tag.get_text(" ", strip=True), allow_decimal=True):
                if not (XAU_USD_MIN <= v <= XAU_USD_MAX) or v > 20000: continue
                candidates.append((900, v))
    if XAU_PRICE_SELECTOR:
        try:
            for tag in soup.select(XAU_PRICE_SELECTOR):
                text = tag.get_text(" ", strip=True)
                if not is_xau_context(text): continue
                for _, v in _numbers_with_positions(text, allow_decimal=True):
                    if (XAU_USD_MIN <= v <= XAU_USD_MAX) and v <= 20000: candidates.append((1000, v))
        except Exception as e: log.warning("Invalid XAU selector: %s", e)
    keywords = ("انس طلا","انس جهانی طلا","اونس طلا","اونس جهانی","gold ounce","xau/usd")
    for tag in soup.find_all(["tr","li","article","section","td","div"]):
        text = tag.get_text(" ", strip=True)
        if not text or len(text) > 800: continue
        compact = text.lower().replace(" ","")
        if not any(k.lower().replace(" ","") in compact for k in keywords): continue
        if any(n in text.lower() for n in ("نقره","silver","platinum","پلاتین")): continue
        for _, v in _numbers_with_positions(text, allow_decimal=True):
            if (XAU_USD_MIN <= v <= XAU_USD_MAX) and v <= 20000: candidates.append((500, v))
    if not candidates: return None
    candidates.sort(key=lambda x: x[0], reverse=True)
    top_conf, top_val = candidates[0]
    if top_conf < 500: return None
    close_vals = [v for c, v in candidates if c >= 400]; close_vals.sort()
    median = close_vals[len(close_vals)//2]
    if abs(top_val - median) / max(median, 1) > 0.05: return None
    return float(top_val)

def save_market_snapshot(symbol, atype, price):
    if price is None or price <= 0: return
    try:
        with db() as c:
            last = c.execute("SELECT price,created_at FROM market_history WHERE symbol=? AND asset_type=? ORDER BY id DESC LIMIT 1", (symbol, atype)).fetchone()
            if last:
                try:
                    age = datetime.now(timezone.utc) - datetime.fromisoformat(last["created_at"])
                    if age.total_seconds() < GOLD_HISTORY_INTERVAL_SECONDS * 0.8: return
                    if abs(float(last["price"]) - float(price)) < 1e-9: return
                except Exception: pass
            c.execute("INSERT INTO market_history(symbol,asset_type,price,created_at) VALUES(?,?,?,?)",
                (symbol, atype, float(price), now_iso()))
            c.execute("DELETE FROM market_history WHERE symbol=? AND asset_type=? AND id NOT IN ("
                "SELECT id FROM market_history WHERE symbol=? AND asset_type=? ORDER BY id DESC LIMIT 1000)",
                (symbol, atype, symbol, atype))
    except Exception: log.exception("market snapshot save: %s", symbol)

def get_market_history(symbol, atype, limit=500):
    try:
        with db() as c:
            rows = c.execute("SELECT price FROM market_history WHERE symbol=? AND asset_type=? ORDER BY id DESC LIMIT ?",
                (symbol, atype, int(limit))).fetchall()
        return pd.Series([float(r["price"]) for r in reversed(rows)], dtype=float)
    except Exception: return pd.Series(dtype=float)

async def gold18_data():
    global GOLD18_CACHE
    now = time.monotonic()
    if GOLD18_CACHE and now - GOLD18_CACHE[0] < PRICE_CACHE_SECONDS: return GOLD18_CACHE[1]
    html = await http_text(GOLD18_URL, ttl=PRICE_CACHE_SECONDS)
    if not html: return None
    price = find_gold18_value(html)
    if price is None or not (GOLD18_TOMAN_MIN <= price <= GOLD18_TOMAN_MAX): return None
    save_market_snapshot("GOLD18", "gold18", price)
    history = get_market_history("GOLD18", "gold18")
    if len(history) == 0: history = pd.Series([price], dtype=float)
    elif abs(float(history.iloc[-1]) - float(price)) > 1e-12:
        history = pd.concat([history, pd.Series([price], dtype=float)], ignore_index=True)
    result = ("GOLD18", history, pd.Series(dtype=float))
    GOLD18_CACHE = (now, result); return result

async def xau_tgju_price():
    global XAU_CACHE
    now = time.monotonic()
    if XAU_CACHE and now - XAU_CACHE[0] < PRICE_CACHE_SECONDS: return XAU_CACHE[1]
    html = await http_text(XAU_TGJU_URL, ttl=PRICE_CACHE_SECONDS)
    if not html: return None
    price = find_xau_value(html)
    if price is None or not (XAU_USD_MIN <= price <= XAU_USD_MAX): return None
    XAU_CACHE = (now, float(price)); return float(price)

async def xau_data():
    price = await xau_tgju_price()
    if price is None: return None
    save_market_snapshot("XAU", "gold", price)
    history = get_market_history("XAU", "gold")
    if len(history) < GOLD_MIN_HISTORY_POINTS: history = history if len(history) else pd.Series([price], dtype=float)
    return "XAU", history, pd.Series(dtype=float)

async def asset_data(symbol, coin_id=None):
    s = norm_symbol(symbol)
    if s == "XAU": return await xau_data()
    if s == "GOLD18": return await gold18_data()
    return await crypto_data(s, coin_id=coin_id)

async def current_price(symbol, coin_id=None):
    s = norm_symbol(symbol)
    cache_key_price = (s, "nobitex_usdt")
    cached = PRICE_CACHE.get(cache_key_price, PRICE_CACHE_SECONDS)
    if cached is not None: return cached
    if s == "GOLD18":
        data = await gold18_data()
        result = {"symbol":s,"price":float(data[1].iloc[-1]),"unit":"تومان برای هر گرم طلای ۱۸ عیار ایران","source":"TGJU"} if data else None
    elif s == "XAU":
        value = await xau_tgju_price()
        result = {"symbol":s,"price":float(value),"unit":"دلار برای هر اونس","source":"TGJU"} if value is not None else None
    else:
        data = await http_json(f"{NOBITEX_BASE_URL}/market/stats", {"srcCurrency":s.lower(),"dstCurrency":"usdt"}, ttl=PRICE_CACHE_SECONDS, retries=2)
        stats = (data or {}).get("stats") or {}
        item = stats.get(f"{s.lower()}-usdt")
        if item:
            price = _safe_float(item.get("latest") or item.get("dayClose"))
            result = {"symbol":s,"price":price,"change24":_safe_float(item.get("dayChange")),"unit":"USDT","source":"Nobitex"}
        else: result = None
    if result: PRICE_CACHE.set(cache_key_price, result)
    return result

def format_live_price(item):
    if not item: return "❌ قیمت در حال حاضر در دسترس نیست."
    s = escape(item["symbol"]); p = item["price"]
    if item["symbol"] == "GOLD18": value = f"{p:,.0f}"
    elif item["symbol"] == "XAU": value = f"{p:,.2f}"
    else:
        number = f"{p:,.0f}" if p >= 1000 else (f"{p:,.4f}".rstrip("0").rstrip(".") if p >= 1 else f"{p:,.8f}".rstrip("0").rstrip("."))
        value = number + " USDT"
    text = f"💰 <b>{s}</b>\nقیمت فعلی: <b>{value}</b>\nواحد: {escape(item['unit'])}"
    if item.get("source"): text += f"\nمنبع: {escape(item['source'])}"
    if "change24" in item: text += f"\nتغییر ۲۴ ساعت: <b>{item['change24']:+.2f}%</b>"
    return text

# ═════════ NOBITEX OHLCV ═════════
async def nobitex_candles(symbol, bar="1H", limit=240):
    s = norm_symbol(symbol)
    resolution = {"5m":"5","15m":"15","1H":"60","4H":"240","1D":"D","D":"D"}.get(bar, str(bar))
    if bar == "1W":
        daily = await nobitex_candles(s, "1D", min(500, max(240, int(limit))))
        if daily is None or len(daily) < 50: return None
        weekly = daily.set_index(pd.to_datetime(daily["ts"], unit="s", utc=True)).resample("W-SUN").agg(
            {"open":"first","high":"max","low":"min","close":"last","volume":"sum"}).dropna().reset_index(names="ts")
        weekly["ts"] = (weekly["ts"].astype("int64") // 10**9).astype(int)
        return weekly.tail(min(500, int(limit))).reset_index(drop=True) if len(weekly) >= 20 else None
    market_symbol = f"{s}{NOBITEX_QUOTE}"
    desired = min(500, max(2, int(limit)))
    key = ("NOBITEX", market_symbol, resolution, int(limit))
    cached = NOBITEX_CANDLE_CACHE.get(key, NOBITEX_CANDLE_CACHE_SECONDS)
    if cached is not None: return cached.copy()
    all_rows = []; cursor_to = int(time.time()); seen_oldest = None; max_pages = 4
    async with _NOBITEX_SEM:
        for page_no in range(max_pages):
            params = {"symbol":market_symbol,"resolution":resolution,"to":str(cursor_to),"countback":"500"}
            data = await http_json(f"{NOBITEX_BASE_URL}/market/udf/history", params,
                ttl=NOBITEX_CANDLE_CACHE_SECONDS if page_no == 0 else 0, retries=2)
            if not data or data.get("s") != "ok": break
            try:
                ts, oo, hh, ll, cc, vv = (data.get(k) or [] for k in ("t","o","h","l","c","v"))
                n = min(map(len, (ts,oo,hh,ll,cc,vv)))
                if n <= 0: break
                page = pd.DataFrame({"ts":ts[:n],"open":oo[:n],"high":hh[:n],"low":ll[:n],"close":cc[:n],"volume":vv[:n]})
                all_rows.append(page)
                page_ts = pd.to_numeric(page["ts"], errors="coerce").dropna()
                if page_ts.empty: break
                oldest = int(page_ts.min())
                if seen_oldest is not None and oldest >= seen_oldest: break
                seen_oldest = oldest
                if sum(len(x) for x in all_rows) >= desired: break
                cursor_to = oldest - 1
            except Exception: break
    if not all_rows: return None
    try:
        df = pd.concat(all_rows, ignore_index=True)
        for col in ("open","high","low","close"): df[col] = pd.to_numeric(df[col], errors="coerce")
        df["volume"] = pd.to_numeric(df["volume"], errors="coerce")
        df["ts"] = pd.to_numeric(df["ts"], errors="coerce")
        df = df.dropna().drop_duplicates("ts").sort_values("ts").reset_index(drop=True)
        seconds = {"1":"60","5":"300","15":"900","30":"1800","60":"3600","180":"10800","240":"14400",
                   "360":"21600","720":"43200","D":"86400"}.get(resolution, 3600)
        now = int(time.time())
        df = df[(df["ts"].astype(int) + int(seconds)) <= now].copy().reset_index(drop=True)
        min_by_resolution = {"5":60,"15":60,"60":80,"240":80,"D":50}
        min_required = min(min_by_resolution.get(resolution, 60), desired)
        if len(df) < min_required: return None
        df["confirm"] = 1
        result = df.tail(desired).reset_index(drop=True)
        NOBITEX_CANDLE_CACHE.set(key, result.copy())
        return result
    except Exception: return None

# ═════════ INDICATORS ═════════
def _wilder_smooth(series, period=14):
    values = pd.to_numeric(pd.Series(series), errors="coerce").astype(float).tolist()
    out = [float("nan")] * len(values)
    if period < 1 or len(values) < period: return pd.Series(out, index=getattr(series, "index", None), dtype=float)
    seed_end = None
    for end in range(period - 1, len(values)):
        window = values[end - period + 1:end + 1]
        if all(pd.notna(v) for v in window):
            seed_end = end; out[end] = sum(window) / period; break
    if seed_end is not None:
        for i in range(seed_end + 1, len(values)):
            value = values[i]
            if pd.notna(value): out[i] = (out[i - 1] * (period - 1) + value) / period
            else: out[i] = out[i - 1]
    return pd.Series(out, index=getattr(series, "index", None), dtype=float)

def _wilder_rsi(close, period=14):
    close = pd.to_numeric(pd.Series(close), errors="coerce").astype(float)
    delta = close.diff(); gain = delta.clip(lower=0); loss = -delta.clip(upper=0)
    avg_gain = _wilder_smooth(gain, period); avg_loss = _wilder_smooth(loss, period)
    rs = avg_gain / avg_loss.replace(0, float("nan"))
    out = 100 - (100 / (1 + rs))
    out = out.where(avg_loss != 0, 100.0)
    out = out.where(avg_gain != 0, 0.0)
    out = out.where((avg_gain != 0) | (avg_loss != 0), 50.0)
    return out.astype(float).fillna(50.0)

def _advanced_indicators(df):
    if df is None or df.empty: return None
    x = df.copy()
    required = ("open","high","low","close","volume")
    for col in required:
        if col not in x.columns: return None
        x[col] = pd.to_numeric(x[col], errors="coerce")
    x = x.replace([float("inf"), float("-inf")], float("nan"))
    x = x.dropna(subset=list(required)).reset_index(drop=True)
    if not x.empty:
        valid = ((x["open"] > 0) & (x["high"] > 0) & (x["low"] > 0) & (x["close"] > 0) & (x["volume"] >= 0)
                 & (x["high"] >= x["low"])
                 & (x["high"] >= x[["open","close"]].max(axis=1))
                 & (x["low"] <= x[["open","close"]].min(axis=1)))
        x = x.loc[valid].reset_index(drop=True)
    if len(x) < 50: return None
    c = x["close"].astype(float); h = x["high"].astype(float)
    l = x["low"].astype(float); v = x["volume"].astype(float)
    ema9 = c.ewm(span=9, adjust=False).mean(); ema21 = c.ewm(span=21, adjust=False).mean()
    ema50 = c.ewm(span=50, adjust=False).mean(); ema200 = c.ewm(span=200, adjust=False, min_periods=200).mean()
    rsi = _wilder_rsi(c, 14)
    macd = c.ewm(span=12, adjust=False).mean() - c.ewm(span=26, adjust=False).mean()
    macd_sig = macd.ewm(span=9, adjust=False).mean(); macd_hist = macd - macd_sig
    tr = pd.concat([h-l, (h-c.shift()).abs(), (l-c.shift()).abs()], axis=1).max(axis=1)
    atr = _wilder_smooth(tr, 14)
    up = h.diff(); down = -l.diff()
    plus_dm = up.where((up > down) & (up > 0), 0.0); minus_dm = down.where((down > up) & (down > 0), 0.0)
    atr_w = _wilder_smooth(tr, 14)
    plus_di = 100 * _wilder_smooth(plus_dm, 14) / atr_w.replace(0, float('nan'))
    minus_di = 100 * _wilder_smooth(minus_dm, 14) / atr_w.replace(0, float('nan'))
    dx = 100 * (plus_di - minus_di).abs() / (plus_di + minus_di).replace(0, float('nan'))
    adx = _wilder_smooth(dx, 14)
    bb_mid = c.rolling(20).mean(); bb_std = c.rolling(20).std(ddof=0)
    bb_upper = bb_mid + 2*bb_std; bb_lower = bb_mid - 2*bb_std
    bb_width = (bb_upper - bb_lower) / bb_mid.replace(0, float('nan')) * 100
    vol_ma20 = v.rolling(20).mean(); vol_ma50 = v.rolling(50).mean()
    obv_step = c.diff().apply(lambda z: 1 if z > 0 else -1 if z < 0 else 0) * v
    obv = obv_step.cumsum()
    typical = (h + l + c) / 3
    vwap = (typical*v).rolling(48, min_periods=10).sum() / v.rolling(48, min_periods=10).sum().replace(0, float('nan'))
    lowest14 = l.rolling(14).min(); highest14 = h.rolling(14).max()
    stoch_k = 100 * (c - lowest14) / (highest14 - lowest14).replace(0, float('nan'))
    stoch_d = stoch_k.rolling(3).mean()
    roc5 = c.pct_change(5) * 100; roc20 = c.pct_change(20) * 100
    returns = c.pct_change() * 100; realized_vol = returns.rolling(30).std()
    return {"c":c,"h":h,"l":l,"v":v,"ema9":ema9,"ema21":ema21,"ema50":ema50,"ema200":ema200,
            "rsi":rsi,"macd":macd,"macd_sig":macd_sig,"macd_hist":macd_hist,"tr":tr,"atr":atr,
            "plus_di":plus_di,"minus_di":minus_di,"adx":adx,"bb_mid":bb_mid,"bb_upper":bb_upper,
            "bb_lower":bb_lower,"bb_width":bb_width,"vol_ma20":vol_ma20,"vol_ma50":vol_ma50,
            "obv":obv,"vwap":vwap,"stoch_k":stoch_k,"stoch_d":stoch_d,"roc5":roc5,"roc20":roc20,
            "realized_vol":realized_vol}

def _market_structure(df, lookback=80):
    x = df.tail(max(40, lookback)).reset_index(drop=True)
    h, l, c = x["high"], x["low"], x["close"]
    swing_highs, swing_lows = [], []; radius = 2
    for i in range(radius, len(x) - radius):
        if h.iloc[i] >= h.iloc[i-radius:i+radius+1].max(): swing_highs.append((i, float(h.iloc[i])))
        if l.iloc[i] <= l.iloc[i-radius:i+radius+1].min(): swing_lows.append((i, float(l.iloc[i])))
    last_highs = swing_highs[-4:]; last_lows = swing_lows[-4:]
    hh = len(last_highs) >= 2 and last_highs[-1][1] > last_highs[-2][1]
    hl = len(last_lows) >= 2 and last_lows[-1][1] > last_lows[-2][1]
    lh = len(last_highs) >= 2 and last_highs[-1][1] < last_highs[-2][1]
    ll = len(last_lows) >= 2 and last_lows[-1][1] < last_lows[-2][1]
    current = float(c.iloc[-1])
    prev_res = last_highs[-1][1] if last_highs else float(h.tail(20).max())
    prev_sup = last_lows[-1][1] if last_lows else float(l.tail(20).min())
    bos_up = current > prev_res and len(last_highs) >= 2
    bos_down = current < prev_sup and len(last_lows) >= 2
    structure = ("BULLISH" if hh and hl else "BEARISH" if lh and ll
                 else "TRANSITION" if hh or hl or lh or ll else "RANGE")
    return {"structure":structure,"hh":hh,"hl":hl,"lh":lh,"ll":ll,
            "bos_up":bos_up,"bos_down":bos_down,"swing_high":prev_res,"swing_low":prev_sup}

def _divergence(close, rsi, window=50):
    c = pd.to_numeric(pd.Series(close).tail(window), errors="coerce").reset_index(drop=True)
    r = pd.to_numeric(pd.Series(rsi).tail(window), errors="coerce").reset_index(drop=True)
    valid = c.notna() & r.notna()
    c, r = c[valid].reset_index(drop=True), r[valid].reset_index(drop=True)
    if len(c) < 18: return "NONE"
    radius = 2; lows, highs = [], []
    for i in range(radius, len(c) - radius):
        cwin = c.iloc[i-radius:i+radius+1]
        if float(c.iloc[i]) <= float(cwin.min()): lows.append((float(c.iloc[i]), float(r.iloc[i])))
        if float(c.iloc[i]) >= float(cwin.max()): highs.append((float(c.iloc[i]), float(r.iloc[i])))
    if len(lows) >= 2:
        p1, p2 = lows[-2], lows[-1]
        if p2[0] < p1[0]*0.997 and p2[1] > p1[1]+2.5: return "BULLISH"
    if len(highs) >= 2:
        p1, p2 = highs[-2], highs[-1]
        if p2[0] > p1[0]*1.003 and p2[1] < p1[1]-2.5: return "BEARISH"
    return "NONE"

def _tf_decision(symbol, df, timeframe):
    min_history = {"5m":60,"15m":60,"1H":80,"4H":80,"1D":50,"1W":20}.get(timeframe, 60)
    if df is None or len(df) < min_history: return None
    z = _advanced_indicators(df)
    if not z: return None
    c, h, l, v = z["c"], z["h"], z["l"], z["v"]
    current = float(c.iloc[-1])
    e9, e21, e50 = map(lambda s: float(s.iloc[-1]), (z["ema9"], z["ema21"], z["ema50"]))
    ema200_available = bool(pd.notna(z["ema200"].iloc[-1]))
    e200 = _safe_float(z["ema200"].iloc[-1]) if ema200_available else None
    rsi = _safe_float(z["rsi"].iloc[-1], 50)
    macd = _safe_float(z["macd"].iloc[-1]); macd_sig = _safe_float(z["macd_sig"].iloc[-1])
    hist = _safe_float(z["macd_hist"].iloc[-1]); prev_hist = _safe_float(z["macd_hist"].iloc[-2], hist)
    atr = max(_safe_float(z["atr"].iloc[-1]), current*0.0001)
    atr_pct = atr / current * 100 if current else 0
    adx = _safe_float(z["adx"].iloc[-1])
    dip = _safe_float(z["plus_di"].iloc[-1]); dim = _safe_float(z["minus_di"].iloc[-1])
    vwap_raw = z["vwap"].iloc[-1]
    vwap_valid = bool(pd.notna(vwap_raw) and _safe_float(vwap_raw) > 0)
    vwap = _safe_float(vwap_raw, current)
    bb_u = _safe_float(z["bb_upper"].iloc[-1], current); bb_l = _safe_float(z["bb_lower"].iloc[-1], current)
    bb_m = _safe_float(z["bb_mid"].iloc[-1], current); bb_width = _safe_float(z["bb_width"].iloc[-1])
    vol_ma20_value = _safe_float(z["vol_ma20"].iloc[-1])
    vol_ratio = (_safe_float(v.iloc[-1] / vol_ma20_value, 0.0) if vol_ma20_value > 0 else 0.0)
    stoch_k = _safe_float(z["stoch_k"].iloc[-1], 50); stoch_d = _safe_float(z["stoch_d"].iloc[-1], 50)
    roc5 = _safe_float(z["roc5"].iloc[-1]); roc20 = _safe_float(z["roc20"].iloc[-1])
    structure = _market_structure(df)
    divergence = _divergence(c, z["rsi"])

    trend = ("BULLISH" if ema200_available and current > e21 > e50 > e200
             else "BEARISH" if ema200_available and current < e21 < e50 < e200
             else "BULLISH_WEAK" if current > e50
             else "BEARISH_WEAK" if current < e50 else "NEUTRAL")
    bull, bear = 0.0, 0.0; rb, rs = [], []
    if ema200_available and current > e21 > e50 > e200: bull += 20; rb.append("روند اصلی صعودی و EMAها هم‌راستا هستند")
    elif ema200_available and current < e21 < e50 < e200: bear += 20; rs.append("روند اصلی نزولی و EMAها هم‌راستا هستند")
    elif current > e50: bull += 9; rb.append("قیمت بالای EMA50 است")
    elif current < e50: bear += 9; rs.append("قیمت زیر EMA50 است")
    if structure["bos_up"]: bull += 14; rb.append("شکست ساختار صعودی (BOS)")
    elif structure["bos_down"]: bear += 14; rs.append("شکست ساختار نزولی (BOS)")
    if structure["structure"] == "BULLISH": bull += 6; rb.append("ساختار HH/HL صعودی")
    elif structure["structure"] == "BEARISH": bear += 6; rs.append("ساختار LH/LL نزولی")
    if macd > macd_sig and hist > prev_hist: bull += 10; rb.append("MACD و مومنتوم تقویت")
    elif macd < macd_sig and hist < prev_hist: bear += 10; rs.append("MACD و مومنتوم تضعیف")
    if 52 <= rsi <= 68: bull += 5; rb.append("RSI سازنده")
    elif 32 <= rsi < 45: bear += 3; rs.append("RSI ضعیف")
    elif rsi > 74: bear += 5; rs.append("RSI بیش‌خرید و ریسک اصلاح")
    elif rsi < 28: bull += 3; rb.append("RSI اشباع فروش؛ نیازمند تأیید")
    if adx >= 25 and dip > dim: bull += 8; rb.append("ADX و +DI صعودی")
    elif adx >= 25 and dim > dip: bear += 8; rs.append("ADX و -DI نزولی")
    elif adx < 18: rb.append("بازار روند قدرتمند ندارد")
    if vol_ratio >= 1.30 and current > c.iloc[-2]: bull += 8; rb.append("حجم تأیید صعودی")
    elif vol_ratio >= 1.30 and current < c.iloc[-2]: bear += 8; rs.append("حجم تأیید نزولی")
    elif vol_ratio < 0.70: rb.append("حجم پایین؛ شکست نیازمند احتیاط")
    if vwap_valid:
        if current > vwap: bull += 3; rb.append("قیمت بالای VWAP")
        else: bear += 3; rs.append("قیمت زیر VWAP")
    if current > bb_m and current < bb_u: bull += 3
    elif current < bb_m and current > bb_l: bear += 3
    if stoch_k > stoch_d and stoch_k < 85: bull += 4
    elif stoch_k < stoch_d and stoch_k > 15: bear += 4
    if divergence == "BULLISH": bull += 6; rb.append("واگرایی مثبت RSI")
    elif divergence == "BEARISH": bear += 6; rs.append("واگرایی منفی RSI")
    extension = (current - e21) / atr if atr else 99.0
    prev_close = float(c.iloc[-2]) if len(c) >= 2 else current
    prev_e21 = _safe_float(z["ema21"].iloc[-2], e21) if len(z["ema21"]) >= 2 else e21
    prev_extension = (prev_close - prev_e21) / atr if atr else 99.0
    if extension > 1.75: bull -= 12; rb.append("قیمت از EMA21 فاصله گرفته؛ ورود تعقیبی پرریسک")
    if extension < -2.5: bear -= 9; rs.append("قیمت از EMA21 بیش از حد نزولی کشیده شده")
    recent_res = float(h.iloc[-21:-1].max()) if len(h) >= 21 else float(h.max())
    recent_sup = float(l.iloc[-21:-1].min()) if len(l) >= 21 else float(l.min())
    breakout_up = current > recent_res; breakout_down = current < recent_sup
    breakout_confirmed = False; fakeout_risk = False
    if breakout_up:
        if vol_ratio >= 1.15 and current > recent_res + 0.15*atr:
            bull += 7; rb.append("شکست مقاومت با حجم و فاصله کافی"); breakout_confirmed = True
        else: bull -= 5; rb.append("شکست بدون تأیید کافی؛ ریسک فیک‌اوت"); fakeout_risk = True
    elif breakout_down:
        if vol_ratio >= 1.15 and current < recent_sup - 0.15*atr:
            bear += 7; rs.append("شکست حمایت با حجم و فاصله کافی"); breakout_confirmed = True
        else: bear -= 5; rs.append("شکست حمایت بدون تأیید کافی؛ ریسک فیک‌اوت"); fakeout_risk = True
    bull, bear = max(0.0, bull), max(0.0, bear)
    edge = bull - bear
    strength = _clamp(45 + max(bull, bear)*0.70 + (8 if adx >= 25 else 0))
    signal_score = _clamp(50 + abs(edge)*1.15)
    ema21_distance_atr = extension
    reclaim_or_pullback = ((-0.35 <= ema21_distance_atr <= 0.75)
                            and (prev_extension <= 0.45 or (prev_close <= prev_e21 and current > e21)))
    early_entry = (timeframe in ("15m","1H","4H") and trend in ("BULLISH","BULLISH_WEAK","NEUTRAL")
        and structure["structure"] != "BEARISH" and e9 >= e21*0.995 and reclaim_or_pullback
        and 47 <= rsi <= 65 and roc5 > -0.10 and roc20 > -0.80 and hist > prev_hist
        and dip >= dim and adx >= 11 and vol_ratio >= 0.75
        and not fakeout_risk and not breakout_up)
    late_move_risk = (ema21_distance_atr > 2.20 or rsi >= 79 or roc5 >= 9.0
                      or (breakout_up and not breakout_confirmed))
    # Standard setup accepts a developing/neutral trend when momentum and structure improve.
    # This avoids requiring a fully mature EMA stack before the move has already happened.
    standard_buy_ok = (bull >= 43 and edge >= 8
        and trend in ("BULLISH","BULLISH_WEAK","NEUTRAL")
        and structure["structure"] in ("BULLISH","TRANSITION","NEUTRAL")
        and 36 < rsi < 76 and adx >= max(10, ADX_MIN_TREND-3)
        and vol_ratio >= 0.65 and ema21_distance_atr <= 2.15
        and not fakeout_risk and not late_move_risk)
    buy_ok = standard_buy_ok or (early_entry and bull >= 34 and edge >= 6)
    sell_ok = (bear >= 55 and edge <= -15 and trend in ("BEARISH","BEARISH_WEAK")
        and structure["structure"] in ("BEARISH","TRANSITION") and 30 < rsi < 58
        and adx >= ADX_MIN_TREND and vol_ratio >= 1.00 and not fakeout_risk)
    candidate = "BUY" if buy_ok else "SELL" if sell_ok else "WAIT"
    blockers = []
    if candidate == "WAIT":
        if trend not in ("BULLISH","BULLISH_WEAK"): blockers.append(f"روند {trend}")
        if structure["structure"] not in ("BULLISH","TRANSITION"): blockers.append(f"ساختار {structure['structure']}")
        if adx < max(10, ADX_MIN_TREND-3): blockers.append(f"ADX {adx:.1f} پایین است")
        if vol_ratio < 0.65: blockers.append(f"حجم {vol_ratio:.2f}×؛ تأیید حجم ضعیف")
        if not (36 < rsi < 76): blockers.append(f"RSI {rsi:.1f} خارج محدوده ورود")
        if late_move_risk: blockers.append("حرکت دیرهنگام/کشیدگی EMA21")
        if fakeout_risk: blockers.append("ریسک فیک‌اوت")
        if bull < 55 and bear < 55: blockers.append(f"امتیاز خرید {bull:.0f}/فروش {bear:.0f}")
        if edge < 15 and edge > -15: blockers.append(f"اختلاف جهت {edge:+.0f} < 15")
    recent_low = float(l.tail(20).min()); recent_high = float(h.tail(20).max())
    if candidate == "BUY":
        stop = min(recent_low, current - 1.35*atr); risk = current - stop
        if risk <= 0: risk = 1.35*atr; stop = current - risk
        targets = [current + 1.5*risk, current + 2.5*risk, current + 3.5*risk]
    elif candidate == "SELL":
        stop = max(recent_high, current + 1.35*atr); risk = stop - current
        if risk <= 0: risk = 1.35*atr; stop = current + risk
        targets = [current - 1.5*risk, current - 2.5*risk, current - 3.5*risk]
    else: stop, risk, targets = 0.0, 0.0, [0.0, 0.0, 0.0]
    rr = abs((targets[1] - current) / risk) if risk else 0.0
    if candidate != "WAIT" and rr < MIN_RR_RATIO:
        candidate = "WAIT"; blockers.append(f"R/R {rr:.2f} < {MIN_RR_RATIO}")
    return {"timeframe":timeframe,"price":current,"ema9":e9,"ema21":e21,"ema50":e50,"ema200":e200,
        "ema200_available":ema200_available,"rsi":rsi,"macd":macd,"macd_signal":macd_sig,
        "macd_hist":hist,"bb_upper":bb_u,"bb_mid":bb_m,"bb_lower":bb_l,
        "bb_position":((current - bb_l) / (bb_u - bb_l) * 100 if bb_u > bb_l else 50),
        "bb_width":bb_width,"atr":atr,"atr_pct":atr_pct,"adx":adx,"di_plus":dip,"di_minus":dim,
        "vwap":vwap,"stoch_k":stoch_k,"stoch_d":stoch_d,"volume_ratio":vol_ratio,
        "roc5":roc5,"roc20":roc20,"support":recent_low,"resistance":recent_res,
        "trend":trend,"structure":structure["structure"],"bos_up":structure["bos_up"],
        "bos_down":structure["bos_down"],"divergence":divergence,
        "breakout_confirmed":breakout_confirmed,"fakeout_risk":fakeout_risk,
        "early_entry":bool(early_entry),
        "entry_stage":"EARLY" if (buy_ok and early_entry and not standard_buy_ok) else "CONFIRMED" if buy_ok else "WAIT",
        "ema21_distance_atr":ema21_distance_atr,"prev_ema21_distance_atr":prev_extension,
        "late_move_risk":bool(late_move_risk),"buy_score":bull,"sell_score":bear,
        "signal_candidate":candidate,"signal_score":signal_score,"strength":strength,
        "probability":_clamp(50 + abs(edge)*0.72 + (7 if vol_ratio >= 1.15 else 0)),
        "reasons_buy":list(dict.fromkeys(rb))[:8],"reasons_sell":list(dict.fromkeys(rs))[:8],
        "signal_blockers":blockers[:6],"stop":stop,"targets":targets,"rr":rr,
        "history_points":len(df),"data_source":"Nobitex OHLCV professional"}
  # ═════════ FALLBACK ANALYSIS (GOLD18/XAU) ═════════
def _rsi(series, period=14):
    series = pd.to_numeric(series, errors="coerce").astype(float)
    delta = series.diff(); gain = delta.clip(lower=0); loss = -delta.clip(upper=0)
    avg_gain = _wilder_smooth(gain, period); avg_loss = _wilder_smooth(loss, period)
    rs = avg_gain / avg_loss.replace(0, float('nan'))
    out = 100 - (100/(1+rs))
    out = out.where(avg_loss != 0, 100.0); out = out.where(avg_gain != 0, 0.0)
    out = out.where((avg_gain != 0) | (avg_loss != 0), 50.0)
    return out

def _atr(p, period=14):
    tr = p.diff().abs(); return _wilder_smooth(tr, period)

def _adx(p, period=14):
    move = p.diff(); up = move.clip(lower=0); down = (-move).clip(lower=0); tr = move.abs()
    atr = _wilder_smooth(tr, period)
    dip = 100 * _wilder_smooth(up, period) / atr.replace(0, float('nan'))
    dim = 100 * _wilder_smooth(down, period) / atr.replace(0, float('nan'))
    dx = 100 * (dip - dim).abs() / (dip + dim).replace(0, float('nan'))
    adx = _wilder_smooth(dx, period)
    return adx, dip, dim

def _format_price(symbol, value):
    value = _safe_float(value)
    if symbol == "GOLD18": return f"{value:,.0f} تومان"
    if symbol == "XAU": return f"{value:,.2f} دلار"
    if abs(value) >= 1000: number = f"{value:,.0f}"
    elif abs(value) >= 1: number = f"{value:,.4f}".rstrip("0").rstrip(".")
    else: number = f"{value:,.8f}".rstrip("0").rstrip(".")
    return number + " USDT"

def technical_analysis(symbol, prices, volumes=None):
    p = pd.to_numeric(pd.Series(prices), errors="coerce")
    p = p.replace([float("inf"), float("-inf")], float("nan")).dropna().astype(float).reset_index(drop=True)
    if len(p) < 50: return None
    ema9 = p.ewm(span=9, adjust=False).mean(); ema21 = p.ewm(span=21, adjust=False).mean()
    ema50 = p.ewm(span=50, adjust=False).mean(); ema200 = p.ewm(span=200, adjust=False, min_periods=200).mean()
    rsi_s = _rsi(p, 14); rsi = _safe_float(rsi_s.iloc[-1], 50)
    macd_line = p.ewm(span=12, adjust=False).mean() - p.ewm(span=26, adjust=False).mean()
    macd_signal = macd_line.ewm(span=9, adjust=False).mean(); macd_hist = macd_line - macd_signal
    bb_mid = p.rolling(20).mean(); bb_std = p.rolling(20).std(ddof=0)
    bb_upper = bb_mid + 2*bb_std; bb_lower = bb_mid - 2*bb_std
    atr_s = _atr(p, 14); atr = _safe_float(atr_s.iloc[-1], 0)
    adx_s, dip_s, dim_s = _adx(p, 14); adx = _safe_float(adx_s.iloc[-1], 0)
    dip = _safe_float(dip_s.iloc[-1], 0); dim = _safe_float(dim_s.iloc[-1], 0)
    current = float(p.iloc[-1])
    e9, e21, e50 = float(ema9.iloc[-1]), float(ema21.iloc[-1]), float(ema50.iloc[-1])
    ema200_available = bool(pd.notna(ema200.iloc[-1])); e200 = _safe_float(ema200.iloc[-1], e50)
    mline, msignal, mhist = float(macd_line.iloc[-1]), float(macd_signal.iloc[-1]), float(macd_hist.iloc[-1])
    prev_hist = _safe_float(macd_hist.iloc[-2], mhist)
    mid = _safe_float(bb_mid.iloc[-1], current); upper = _safe_float(bb_upper.iloc[-1], current); lower = _safe_float(bb_lower.iloc[-1], current)
    r1 = ((current / p.iloc[-2]) - 1) * 100 if p.iloc[-2] else 0
    r6 = ((current / p.iloc[-7]) - 1) * 100 if len(p) >= 7 and p.iloc[-7] else r1
    r24 = ((current / p.iloc[-25]) - 1) * 100 if len(p) >= 25 and p.iloc[-25] else r6
    r72 = ((current / p.iloc[-73]) - 1) * 100 if len(p) >= 73 and p.iloc[-73] else r24
    recent = p.tail(min(50, len(p)))
    resistance = float(recent.max()); support = float(recent.min())
    atr_pct = (atr / current * 100) if current else 0
    bb_position = ((current - lower) / (upper - lower) * 100) if upper > lower else 50
    if ema200_available and current > e9 > e21 > e50 and current > e200: trend = "BULLISH"
    elif ema200_available and current < e9 < e21 < e50 and current < e200: trend = "BEARISH"
    elif current > e50: trend = "BULLISH_WEAK"
    elif current < e50: trend = "BEARISH_WEAK"
    else: trend = "NEUTRAL"
    components = [1 if current > e21 else -1, 1 if e9 > e21 else -1, 1 if e21 > e50 else -1,
                  (1 if current > e200 else -1) if ema200_available else 0,
                  1 if 50 <= rsi <= 68 else -1 if rsi < 40 or rsi > 75 else 0,
                  1 if mhist > 0 else -1, 1 if adx >= 20 else 0,
                  1 if r6 > 0 else -1 if r6 < 0 else 0]
    strength = float(max(10, min(95, 50 + sum(components) * 5)))
    buy_points = 0.0; sell_points = 0.0; reasons_buy, reasons_sell = [], []
    if current > e21 > e50: buy_points += 18; reasons_buy.append("روند و EMA تأیید")
    elif current < e21 < e50: sell_points += 18; reasons_sell.append("روند و EMA تأیید")
    if mline > msignal and mhist > prev_hist: buy_points += 16; reasons_buy.append("MACD صعودی")
    elif mline < msignal and mhist < prev_hist: sell_points += 16; reasons_sell.append("MACD نزولی")
    if 52 <= rsi <= 68: buy_points += 12; reasons_buy.append("RSI مناسب خرید")
    elif 32 <= rsi <= 48: sell_points += 12; reasons_sell.append("RSI مناسب فروش")
    if adx >= 25 and dip > dim: buy_points += 14; reasons_buy.append("قدرت روند +DI")
    elif adx >= 25 and dim > dip: sell_points += 14; reasons_sell.append("قدرت روند -DI")
    if current > mid and current < upper*0.995: buy_points += 10; reasons_buy.append("موقعیت Bollinger مناسب")
    elif current < mid and current > lower*1.005: sell_points += 10; reasons_sell.append("موقعیت Bollinger مناسب")
    if r6 > 0 and r24 > 0: buy_points += 10; reasons_buy.append("مومنتوم مثبت")
    elif r6 < 0 and r24 < 0: sell_points += 10; reasons_sell.append("مومنتوم منفی")
    vol_confirm = None
    if volumes is not None:
        v = pd.Series(volumes, dtype=float)
        if len(v) > len(p): v = v.iloc[-len(p):].reset_index(drop=True)
        elif len(v) < len(p): v = pd.concat([pd.Series([float("nan")]*(len(p)-len(v))), v], ignore_index=True)
        v = v.dropna()
        if len(v) >= 20:
            vma = v.rolling(20).mean().iloc[-1]
            if vma and vma > 0:
                vol_confirm = bool(v.iloc[-1] >= vma*1.10)
                if vol_confirm and r1 > 0: buy_points += 10; reasons_buy.append("حجم تأییدکننده")
                elif vol_confirm and r1 < 0: sell_points += 10; reasons_sell.append("حجم تأییدکننده")
    best = max(buy_points, sell_points); second = min(buy_points, sell_points)
    direction = "BUY" if buy_points > sell_points else "SELL" if sell_points > buy_points else "WAIT"
    score = float(best)
    gold_threshold = max(60, SIGNAL_MIN_SCORE - 15)
    candidate = direction if score >= gold_threshold and (score - second) >= 15 else "WAIT"
    if candidate == "BUY":
        stop = current - max(atr*1.5, current*0.005); risk = max(current - stop, current*0.003)
        targets = [current + risk*1.5, current + risk*2.5, current + risk*3.5]
    elif candidate == "SELL":
        stop = current + max(atr*1.5, current*0.005); risk = max(stop - current, current*0.003)
        targets = [current - risk*1.5, current - risk*2.5, current - risk*3.5]
    else: stop, targets, risk = 0.0, [0.0, 0.0, 0.0], 0.0
    rr = 0.0 if not risk else abs((targets[1] - current) / risk)
    if candidate != "WAIT" and rr < MIN_RR_RATIO: candidate = "WAIT"
    probability = float(max(5, min(95, 50 + (score - second) * 0.9)))
    blockers = []
    if candidate == "WAIT":
        if score < gold_threshold: blockers.append(f"امتیاز {score:.0f} < {gold_threshold}")
        if (score - second) < 15: blockers.append(f"اختلاف {(score-second):.0f} < 15")
        if trend not in ("BULLISH","BULLISH_WEAK"): blockers.append(f"روند {trend}")
    return {"symbol":symbol,"price":current,"ema9":e9,"ema21":e21,"ema50":e50,"ema200":e200,
        "rsi":rsi,"macd":mline,"macd_signal":msignal,"macd_hist":mhist,
        "bb_upper":upper,"bb_mid":mid,"bb_lower":lower,"bb_position":bb_position,
        "atr":atr,"atr_pct":atr_pct,"adx":adx,"di_plus":dip,"di_minus":dim,
        "r1":float(r1),"r6":float(r6),"r24":float(r24),"r72":float(r72),
        "support":support,"resistance":resistance,"trend":trend,"strength":strength,
        "signal_candidate":candidate,"signal_score":score,"buy_score":buy_points,"sell_score":sell_points,
        "probability":probability,"reasons_buy":reasons_buy,"reasons_sell":reasons_sell,
        "signal_blockers":blockers,"stop":stop,"targets":targets,"rr":rr,
        "volume_confirm":vol_confirm,"ema200_available":ema200_available,
        "history_points":len(p),"adx_method":"close-only directional proxy",
        "data_quality_warning":"تحلیل بر پایه قیمت بسته‌شدن؛ ADX/DI جایگزین ADX مبتنی بر OHLC نیست.",
        "signal":"WAIT","confirmed":False,"confirmations":0,
        "data_source":"TGJU (close-only)" if symbol in ("GOLD18","XAU") else "Nobitex (close-only fallback)"}

# ═════════ BACKTEST ═════════
def walk_forward_backtest(prices, horizon=6, fee_pct=0.10, min_trades=4):
    try:
        p = pd.to_numeric(pd.Series(prices), errors="coerce").replace([float("inf"), float("-inf")], float("nan")).dropna().astype(float).reset_index(drop=True)
        p = p[p > 0].reset_index(drop=True)
        if len(p) < max(100, horizon+40): return {"available":False,"points":int(len(p)),"reason":"تاریخچه کافی نیست"}
        ema9 = p.ewm(span=9, adjust=False).mean(); ema21 = p.ewm(span=21, adjust=False).mean()
        delta = p.diff(); gain = delta.clip(lower=0).ewm(alpha=1/14, adjust=False, min_periods=14).mean()
        loss = (-delta.clip(upper=0)).ewm(alpha=1/14, adjust=False, min_periods=14).mean()
        rs = gain / loss.replace(0, float("nan")); rsi = (100 - 100/(1+rs)).fillna(50)
        trades = []; last_signal_index = len(p) - horizon - 1; i = 30
        while i <= last_signal_index:
            if ema9.iloc[i] > ema21.iloc[i] and 48 <= rsi.iloc[i] <= 70: direction = 1
            elif ema9.iloc[i] < ema21.iloc[i] and 30 <= rsi.iloc[i] <= 52: direction = -1
            else: i += 1; continue
            entry_i = i+1; exit_i = min(entry_i+int(horizon), len(p)-1)
            if exit_i <= entry_i: i += 1; continue
            gross = (float(p.iloc[exit_i]) / float(p.iloc[entry_i]) - 1.0) * 100.0 * direction
            net = gross - max(0.0, float(fee_pct))
            trades.append({"net":net,"gross":gross,"entry":entry_i,"exit":exit_i}); i = exit_i
        if len(trades) < min_trades:
            return {"available":False,"points":int(len(p)),"trades":len(trades),"reason":f"معاملات کافی نیست ({len(trades)})"}
        returns = [t["net"] for t in trades]; equity = 1.0; curve = [equity]
        for ret in returns: equity *= max(0.000001, 1+ret/100.0); curve.append(equity)
        peak = curve[0]; max_dd = 0.0
        for val in curve:
            peak = max(peak, val)
            if peak > 0: max_dd = max(max_dd, (peak-val)/peak*100.0)
        return {"available":True,"points":int(len(p)),"trades":len(trades),
            "win_rate":sum(1 for x in returns if x > 0)/len(returns)*100.0,
            "avg_return":sum(returns)/len(returns),"total_return":(equity-1)*100.0,
            "max_drawdown":max_dd,"horizon":int(horizon),"fee_pct":max(0.0, float(fee_pct)),
            "method":"EMA9/EMA21 + RSI، ورود کندل بعد، خروج پس از افق ثابت"}
    except Exception as exc:
        log.warning("walk-forward backtest failed: %s", exc)
        return {"available":False,"reason":"محاسبه ناموفق"}

def backtest_text(result, symbol):
    if symbol == "BTC": return ""
    if not result: return "🧪 بک‌تست: داده در دسترس نیست.\n"
    if not result.get("available"):
        pts = result.get("points"); pts_text = f" | نقاط: {pts}" if pts is not None else ""
        return f"🧪 بک‌تست: <b>قابل گزارش نیست</b>{pts_text}\nعلت: {escape(str(result.get('reason','داده کافی نیست')))}\n"
    is_gold = symbol in ("GOLD18","XAU")
    source_line = ("منبع: اسنپ‌شات‌های TGJU\n" if is_gold else "منبع: کندل‌های ۱ساعته نوبیتکس\n")
    horizon_label = (f"افق ≈ {result['horizon']*max(1, GOLD_HISTORY_INTERVAL_SECONDS//60)} دقیقه"
                     if is_gold else "کندل ۱ساعته")
    return ("🧪 <b>بک‌تست تاریخی</b>\n"
        f"نمونه: {result['points']} | معاملات: {result['trades']} | {horizon_label}\n"
        + source_line
        + f"برد: <b>{result['win_rate']:.1f}%</b> | میانگین خالص: <b>{result['avg_return']:+.2f}%</b>\n"
        + f"بازده تجمعی: <b>{result['total_return']:+.2f}%</b> | Max DD: <b>{result['max_drawdown']:.2f}%</b>\n"
        + f"کارمزد: {result['fee_pct']:.2f}% رفت‌وبرگشت\n"
        + "⚠️ آزمون ساده EMA/RSI؛ تضمین آینده نیست.\n")

# ═════════ UNIVERSAL CRYPTO ANALYSIS ═════════
def _crypto_ichimoku_profile(df):
    if df is None or len(df) < 60: return {}
    h = pd.to_numeric(df["high"], errors="coerce"); l = pd.to_numeric(df["low"], errors="coerce")
    c = pd.to_numeric(df["close"], errors="coerce"); v = pd.to_numeric(df["volume"], errors="coerce").fillna(0)
    tenkan = (h.rolling(9).max() + l.rolling(9).min()) / 2
    kijun = (h.rolling(26).max() + l.rolling(26).min()) / 2
    span_a = ((tenkan+kijun)/2).shift(26)
    span_b = ((h.rolling(52).max() + l.rolling(52).min())/2).shift(26)
    price = float(c.iloc[-1]); sa, sb = _safe_float(span_a.iloc[-1]), _safe_float(span_b.iloc[-1])
    cloud_top, cloud_bottom = max(sa, sb), min(sa, sb)
    cloud_state = "ABOVE" if price > cloud_top else "BELOW" if price < cloud_bottom else "INSIDE"
    sample = pd.DataFrame({"price":c.tail(180),"volume":v.tail(180)}).dropna()
    sample = sample[sample["volume"] > 0]; vp = {}
    if len(sample) >= 20 and sample["price"].max() > sample["price"].min():
        bins = pd.cut(sample["price"], bins=24, duplicates="drop")
        grouped = sample.groupby(bins, observed=False)["volume"].sum()
        grouped = grouped[grouped > 0].sort_values(ascending=False)
        if len(grouped):
            poc_interval = grouped.index[0]; poc = float((poc_interval.left + poc_interval.right)/2)
            total = float(grouped.sum()); selected, accum = [], 0.0
            for interval, vol in grouped.items():
                selected.append(interval); accum += float(vol)
                if accum >= total*0.70: break
            vp = {"poc":poc,"value_area_low":float(min(x.left for x in selected)),
                  "value_area_high":float(max(x.right for x in selected))}
    return {"tenkan":_safe_float(tenkan.iloc[-1]),"kijun":_safe_float(kijun.iloc[-1]),
            "cloud_top":cloud_top,"cloud_bottom":cloud_bottom,"cloud_state":cloud_state, **vp}

def _crypto_pattern_scan(df):
    if df is None or len(df) < 45: return []
    x = df.tail(100).reset_index(drop=True); highs, lows = [], []
    for i in range(2, len(x)-2):
        hi = float(x["high"].iloc[i]); lo = float(x["low"].iloc[i])
        if hi >= float(x["high"].iloc[i-2:i+3].max()): highs.append((i, hi))
        if lo <= float(x["low"].iloc[i-2:i+3].min()): lows.append((i, lo))
    found = []
    if len(highs) >= 2:
        a, b = highs[-2], highs[-1]
        if abs(a[1]-b[1])/max(a[1], b[1]) <= 0.015: found.append("احتمال سقف دوقلو")
    if len(lows) >= 2:
        a, b = lows[-2], lows[-1]
        if abs(a[1]-b[1])/max(a[1], b[1]) <= 0.015: found.append("احتمال کف دوقلو")
    if len(highs) >= 3 and len(lows) >= 3:
        h3, l3 = highs[-3:], lows[-3:]
        if h3[0][1] > h3[1][1] > h3[2][1] and l3[0][1] < l3[1][1] < l3[2][1]: found.append("مثلث متقارن")
        if h3[1][1] > h3[0][1]*1.01 and h3[1][1] > h3[2][1]*1.01: found.append("الگوی سر و شانه")
    return found[:3]

def _crypto_backtest_six_months(df, symbol, fee_pct=0.10):
    if df is None or len(df) < 100: return {"available":False,"reason":"کمتر از ۱۰۰ کندل"}
    x = df.tail(190).reset_index(drop=True).copy()
    c, h, l, o, v = (x[k].astype(float) for k in ("close","high","low","open","volume"))
    rsi = _wilder_rsi(c, 14); sma50 = c.rolling(50).mean()
    macd = c.ewm(span=12, adjust=False).mean() - c.ewm(span=26, adjust=False).mean()
    macd_sig = macd.ewm(span=9, adjust=False).mean(); vol_avg14 = v.rolling(14).mean()
    trades = []; i = 60
    while i < len(x)-2:
        div = _divergence(c.iloc[:i+1], rsi.iloc[:i+1], window=35)
        macd_div = _divergence(c.iloc[:i+1], macd.iloc[:i+1], window=35)
        vol_ok = vol_avg14.iloc[i] > 0 and v.iloc[i] > vol_avg14.iloc[i]
        bullish = (c.iloc[i] > sma50.iloc[i] and rsi.iloc[i] < 30 and vol_ok and (div == "BULLISH" or macd_div == "BULLISH"))
        change7 = ((float(c.iloc[i])/float(c.iloc[i-7]))-1)*100 if c.iloc[i-7] else 0
        bearish = bool(vol_avg14.iloc[i] > 0 and rsi.iloc[i] > 70 and (div == "BEARISH" or macd_div == "BEARISH")
                       and v.iloc[i] < vol_avg14.iloc[i] and change7 >= 8.0)
        direction = 1 if bullish else -1 if bearish else 0
        if not direction: i += 1; continue
        entry_i = i+1; entry = float(o.iloc[entry_i])
        if entry <= 0: i += 1; continue
        stop = entry*(1-0.0075*direction); target = entry*(1+0.0225*direction)
        exit_i, exit_price, reason = min(entry_i+10, len(x)-1), float(c.iloc[min(entry_i+10, len(x)-1)]), "time"
        for j in range(entry_i, min(entry_i+11, len(x))):
            hit_stop = float(l.iloc[j]) <= stop if direction == 1 else float(h.iloc[j]) >= stop
            hit_target = float(h.iloc[j]) >= target if direction == 1 else float(l.iloc[j]) <= target
            if hit_stop and hit_target: exit_i, exit_price, reason = j, stop, "stop_first"; break
            if hit_stop: exit_i, exit_price, reason = j, stop, "stop"; break
            if hit_target: exit_i, exit_price, reason = j, target, "target"; break
        gross = ((exit_price/entry)-1)*100*direction; net = gross - max(0.0, fee_pct)
        trades.append({"net":net,"gross":gross,"reason":reason}); i = exit_i+1
    if len(trades) < 4:
        return {"available":False,"points":len(x),"trades":len(trades),"reason":f"تنها {len(trades)} معامله"}
    rets = [t["net"] for t in trades]; wins = [z for z in rets if z > 0]; losses = [z for z in rets if z < 0]
    gross_profit, gross_loss = sum(wins), abs(sum(losses))
    equity, peak, max_dd = 1.0, 1.0, 0.0
    for ret in rets:
        equity *= max(0.000001, 1+ret/100); peak = max(peak, equity); max_dd = max(max_dd, (peak-equity)/peak*100)
    return {"available":True,"points":len(x),"trades":len(trades),
            "win_rate":len(wins)/len(trades)*100,
            "profit_factor":gross_profit/gross_loss if gross_loss else None,
            "max_drawdown":max_dd,"total_return":(equity-1)*100,
            "avg_return":sum(rets)/len(rets),"fee_pct":fee_pct,
            "method":f"{symbol} daily RSI14+SMA50+volume14+divergence"}

async def _universal_crypto_prompt_analysis(symbol, tfs):
    fetched = await asyncio.gather(nobitex_candles(symbol,"1H",240), nobitex_candles(symbol,"4H",240),
                                   nobitex_candles(symbol,"1D",240), return_exceptions=True)
    frames = {}
    for tf, frame in zip(("1H","4H","1D"), fetched):
        if isinstance(frame, Exception) or frame is None: continue
        frames[tf] = frame
    if "1D" not in frames or "4H" not in frames or "1H" not in frames:
        return {"data_complete":False,"missing":[x for x in ("1H","4H","1D") if x not in frames]}
    daily = frames["1D"]; daily_close = daily["close"].astype(float); daily_vol = daily["volume"].astype(float)
    daily_sma50 = _safe_float(daily_close.rolling(50).mean().iloc[-1])
    daily_rsi = _safe_float(_wilder_rsi(daily_close, 14).iloc[-1], 50)
    daily_vol_avg14 = _safe_float(daily_vol.rolling(14).mean().iloc[-1])
    daily_vol_ratio = daily_vol.iloc[-1]/daily_vol_avg14 if daily_vol_avg14 > 0 else 0
    daily_div = _divergence(daily_close, _wilder_rsi(daily_close, 14))
    metrics, patterns = {}, {}
    for tf, frame in frames.items():
        z = _advanced_indicators(frame)
        if not z: continue
        profile = _crypto_ichimoku_profile(frame)
        metrics[tf] = {"price":float(z["c"].iloc[-1]),"rsi":_safe_float(z["rsi"].iloc[-1], 50),
            "macd":_safe_float(z["macd"].iloc[-1]),"macd_signal":_safe_float(z["macd_sig"].iloc[-1]),
            "macd_hist":_safe_float(z["macd_hist"].iloc[-1]),"macd_hist_prev":_safe_float(z["macd_hist"].iloc[-2]),
            "volume_ratio":(_safe_float(z["v"].iloc[-1])/_safe_float(z["vol_ma20"].iloc[-1], 1)
                            if _safe_float(z["vol_ma20"].iloc[-1]) > 0 else 0),
            "bollinger_position":((_safe_float(z["c"].iloc[-1])-_safe_float(z["bb_lower"].iloc[-1]))/
                                  (_safe_float(z["bb_upper"].iloc[-1])-_safe_float(z["bb_lower"].iloc[-1]))*100
                                  if _safe_float(z["bb_upper"].iloc[-1]) > _safe_float(z["bb_lower"].iloc[-1]) else 50),
            "bollinger_upper":_safe_float(z["bb_upper"].iloc[-1]),"bollinger_lower":_safe_float(z["bb_lower"].iloc[-1]),
            "obv_rising":bool(z["obv"].iloc[-1] > z["obv"].iloc[-6]) if len(z["obv"]) >= 6 else False,
            "divergence":_divergence(z["c"], z["rsi"]),"macd_divergence":_divergence(z["c"], z["macd"]),
            "support":float(frame["low"].tail(30).min()),"resistance":float(frame["high"].tail(30).max()),
            "ichimoku":profile,"pattern":_crypto_pattern_scan(frame)}
    m1, m4, md = metrics.get("1H", {}), metrics.get("4H", {}), metrics.get("1D", {})
    price = _safe_float(md.get("price"))
    bullish_divergence = any(m.get(key) == "BULLISH" for m in (m1,m4,md) for key in ("divergence","macd_divergence")) or daily_div == "BULLISH"
    bearish_divergence = any(m.get(key) == "BEARISH" for m in (m1,m4,md) for key in ("divergence","macd_divergence")) or daily_div == "BEARISH"
    # Independent overlay is advisory: accept either a pullback/reclaim or a momentum
    # continuation setup; it must not demand an extreme RSI<30 on every opportunity.
    m1_rsi = _safe_float(m1.get("rsi"), 50); m4_rsi = _safe_float(m4.get("rsi"), 50)
    m1_price = _safe_float(m1.get("price")); m4_price = _safe_float(m4.get("price"))
    m1_ichi = (m1.get("ichimoku") or {}).get("cloud_state")
    m4_ichi = (m4.get("ichimoku") or {}).get("cloud_state")
    reclaim_setup = (m1_rsi <= 58 and m4_rsi <= 68 and
        (bullish_divergence or m1.get("obv_rising") or
         (_safe_float(m1.get("macd_hist")) > _safe_float(m1.get("macd_hist_prev")))))
    momentum_setup = (m1_rsi >= 48 and m1_rsi <= 72 and m4_rsi <= 74
        and _safe_float(m1.get("macd_hist")) > 0
        and _safe_float(m4.get("macd_hist")) >= 0
        and m1_price > 0 and m4_price > 0
        and (m1_ichi != "BELOW" or m4_ichi != "BELOW")
        and daily_vol_ratio >= 0.70)
    buy_condition = (daily_sma50 > 0 and price >= daily_sma50 * 0.97
        and (reclaim_setup or momentum_setup))
    daily_change7 = ((price/float(daily_close.iloc[-8]))-1)*100 if len(daily_close) >= 8 and daily_close.iloc[-8] else 0
    fomo_proxy = daily_change7 >= 8
    bearish_condition = (max(_safe_float(m1.get("rsi"), 50), _safe_float(m4.get("rsi"), 50)) > 70
        and bearish_divergence and daily_vol_ratio < 1.0 and fomo_proxy)
    candidate = "BUY" if buy_condition else "SELL" if bearish_condition else "WAIT"
    entry = price; stop = target1 = target2 = rr = 0.0
    if candidate in ("BUY","SELL") and price > 0:
        direction = 1 if candidate == "BUY" else -1
        stop = entry*(1-0.0075*direction); target1 = entry*(1+0.0225*direction)
        target2 = entry*(1+0.03*direction); rr = 0.0225/0.0075
    backtest = _crypto_backtest_six_months(daily, symbol)
    return {"data_complete":True,"timeframes":metrics,"daily_sma50":daily_sma50,"daily_rsi":daily_rsi,
            "daily_volume_ratio":daily_vol_ratio,"daily_divergence":daily_div,
            "daily_change7":daily_change7,"fomo_proxy":fomo_proxy,
            "candidate":candidate,"entry":entry,"stop":stop,"target1":target1,"target2":target2,"rr":rr,
            "backtest":backtest,
            "fundamental_status":"داده آن‌چین/اخبار/شبکه‌های اجتماعی متصل نیست."}

def universal_crypto_prompt_report(a):
    b = a.get("prompt_analysis") or {}
    symbol = a.get("symbol", "")
    if not b: return ""
    if not b.get("data_complete"):
        missing = "، ".join(b.get("missing") or [])
        return f"\n🧠 <b>موتور جامع {escape(symbol)}</b>\nداده ناقص: {escape(missing)}\n"
    tf_names = {"1H":"۱ساعته","4H":"۴ساعته","1D":"روزانه"}
    tf_lines = []
    for tf in ("1H","4H","1D"):
        m = b.get("timeframes", {}).get(tf)
        if not m: continue
        ichi = m.get("ichimoku") or {}
        cloud = {"ABOVE":"بالای ابر","BELOW":"زیر ابر","INSIDE":"داخل ابر"}.get(ichi.get("cloud_state"), "?")
        div = {"BULLISH":"واگرایی مثبت","BEARISH":"واگرایی منفی","NONE":"بدون واگرایی"}.get(m.get("divergence"), "?")
        tf_lines.append(f"• {tf_names[tf]}: RSI {m['rsi']:.1f} | بولینگر {m.get('bollinger_position', 50):.0f}% | حجم {m['volume_ratio']:.2f}× | {div} | {cloud}")
    profile = b.get("timeframes", {}).get("4H", {}).get("ichimoku", {})
    vp = (f"POC: {_format_price(symbol, profile['poc'])}" if profile.get("poc") else "پروفایل حجم: داده کافی نیست")
    patterns = []
    for tf in ("4H","1D"): patterns.extend(b.get("timeframes", {}).get(tf, {}).get("pattern", []))
    pattern_text = "، ".join(dict.fromkeys(patterns)) if patterns else "الگوی کلاسیک قابل اتکا نبود"
    sig = {"BUY":"🟢 خرید","SELL":"🔴 فروش","WAIT":"🟡 انتظار"}.get(b.get("candidate"), "انتظار")
    levels = ""
    if b.get("candidate") in ("BUY","SELL"):
        levels = (f"\nورود: <b>{_format_price(symbol, b['entry'])}</b> | SL: <b>{_format_price(symbol, b['stop'])}</b>\n"
                  f"TP1: <b>{_format_price(symbol, b['target1'])}</b> | TP2: <b>{_format_price(symbol, b['target2'])}</b> | RR: <b>1:{b['rr']:.1f}</b>\n")
    bt = b.get("backtest") or {}
    if bt.get("available"):
        pf = f"{bt['profit_factor']:.2f}" if bt.get("profit_factor") is not None else "∞"
        bt_text = f"بک‌تست ۶ماهه: {bt['trades']} معامله | برد {bt['win_rate']:.1f}% | PF {pf} | DD {bt['max_drawdown']:.2f}%\n"
    else: bt_text = f"بک‌تست: {escape(str(bt.get('reason','داده ناکافی')))}\n"
    return (f"\n🧠 <b>موتور جامع {escape(symbol)}</b>\n" + "\n".join(tf_lines) + "\n"
        + f"📍 MA50: {_format_price(symbol, b.get('daily_sma50', 0))} | حجم {b.get('daily_volume_ratio', 0):.2f}× | واگرایی: {b.get('daily_divergence', 'NONE')}\n"
        + f"📊 {vp}\n🔺 الگوها: {escape(pattern_text)}\n"
        + f"🧪 استراتژی مستقل: <b>{sig}</b>\n" + levels + bt_text
        + "⚠️ تضمین آینده نیست.\n")

async def nobitex_orderbook_metrics(symbol):
    market_symbol = f"{norm_symbol(symbol)}{NOBITEX_QUOTE}"
    data = await http_json(f"{NOBITEX_BASE_URL}/v3/orderbook/{market_symbol}", ttl=10, retries=1)
    if not data or data.get("status") != "ok": return None
    bids, asks = data.get("bids") or [], data.get("asks") or []
    if not bids or not asks: return None
    try:
        bid_value = sum(float(p)*float(q) for p, q in bids[:20])
        ask_value = sum(float(p)*float(q) for p, q in asks[:20])
        total = bid_value + ask_value
        best_bid, best_ask = float(bids[0][0]), float(asks[0][0])
        mid = (best_bid + best_ask)/2
        if total <= 0 or mid <= 0 or best_ask < best_bid: return None
        return {"imbalance":(bid_value-ask_value)/total,"spread_pct":(best_ask-best_bid)/mid*100,
                "bid_value":bid_value,"ask_value":ask_value}
    except (TypeError, ValueError, IndexError, ZeroDivisionError): return None

# ═══════════════════════════════════════════════════════════════
# ★ professional_crypto_analysis با PRO LAYER یکپارچه ★
# ═══════════════════════════════════════════════════════════════
async def professional_crypto_analysis(symbol):
    s = norm_symbol(symbol)
    cache_key_a = ("prof", s)
    cached = ANALYSIS_CACHE.get(cache_key_a, ANALYSIS_CACHE_SECONDS)
    if cached is not None: return cached
    bars = {"5m":240,"15m":240,"1H":240,"4H":240,"1D":240,"1W":240}
    async def one(tf, limit): return tf, await nobitex_candles(symbol, tf, limit)
    pairs = await asyncio.gather(*(one(tf, n) for tf, n in bars.items()), return_exceptions=True)
    tfs = {}; bar_counts = {tf: 0 for tf in bars}
    for item in pairs:
        if isinstance(item, Exception): continue
        tf, df = item; bar_counts[tf] = 0 if df is None else len(df)
        try:
            a = _tf_decision(symbol, df, tf)
            if a: tfs[tf] = a
        except Exception: log.exception("TF engine error %s %s", symbol, tf)
    mandatory_tfs = ("1H","4H","1D")
    missing_tfs = [tf for tf in mandatory_tfs if tf not in tfs]
    if missing_tfs: return None
    weights = {"5m":0.05,"15m":0.10,"1H":0.20,"4H":0.30,"1D":0.25,"1W":0.10}
    total_w = sum(weights[k] for k in tfs); weights = {k: weights[k]/total_w for k in tfs}
    bull = sum(weights[k]*tfs[k]["buy_score"] for k in tfs)
    bear = sum(weights[k]*tfs[k]["sell_score"] for k in tfs)
    edge = bull - bear
    buy_agreement = sum(weights[k] for k in tfs if tfs[k]["signal_candidate"] == "BUY")
    sell_agreement = sum(weights[k] for k in tfs if tfs[k]["signal_candidate"] == "SELL")
    bullish_trend_weight = sum(weights[k] for k in tfs if tfs[k]["trend"] in ("BULLISH","BULLISH_WEAK"))
    bearish_trend_weight = sum(weights[k] for k in tfs if tfs[k]["trend"] in ("BEARISH","BEARISH_WEAK"))
    main = tfs.get("4H") or tfs.get("1H") or tfs.get("1D")
    trend4 = tfs.get("4H", main).get("trend"); structure4 = tfs.get("4H", main).get("structure")
    trend1d = tfs.get("1D", main).get("trend"); trend1w = tfs.get("1W", {}).get("trend", "UNAVAILABLE")
    structure1d = tfs.get("1D", main).get("structure")
    early_buy_weight = sum(weights[k] for k in tfs if tfs[k].get("early_entry") and k in ("15m","1H","4H"))
    bearish_regime = ("BEARISH","BEARISH_WEAK"); bullish_regime = ("BULLISH","BULLISH_WEAK")
    # A single weak/bearish higher timeframe is a caution, not an automatic veto.
    # Veto only when both 4H and 1D structure/trend are decisively bearish.
    strong_4h_bear = (trend4 == "BEARISH" and structure4 == "BEARISH")
    strong_1d_bear = (trend1d == "BEARISH" and structure1d == "BEARISH")
    strong_1w_bear = (trend1w == "BEARISH" and _safe_float(tfs.get("1W", {}).get("sell_score")) >= 55)
    early_buy_veto = (strong_4h_bear and strong_1d_bear) or (strong_1w_bear and strong_4h_bear)
    mature_buy_veto = (strong_4h_bear and strong_1d_bear) or (strong_1w_bear and strong_4h_bear) or bullish_trend_weight < 0.20
    buy_veto = mature_buy_veto and (early_buy_weight < 0.25 or early_buy_veto)
    sell_veto = (trend4 not in bearish_regime or structure4 not in ("BEARISH","TRANSITION")
        or trend1d in bullish_regime or structure1d == "BULLISH"
        or trend1w in bullish_regime or bearish_trend_weight < 0.55)
    entry_tfs = [tfs[k] for k in ("15m","1H","4H") if k in tfs]
    early_tfs = [v for v in entry_tfs if v.get("early_entry")]
    late_tfs = [v for v in entry_tfs if v.get("late_move_risk")]
    stretched_count = sum(1 for v in entry_tfs
        if (_safe_float(v.get("ema21_distance_atr"), 99) > 2.35
            or _safe_float(v.get("rsi"), 50) >= 80 or bool(v.get("late_move_risk"))))
    one_hour_late = bool(tfs.get("1H") and (
        _safe_float(tfs["1H"].get("ema21_distance_atr"), 99) > 2.60
        or _safe_float(tfs["1H"].get("rsi"), 50) >= 82))
    aggregate_late_risk = one_hour_late or stretched_count >= 2
    aggregate_early_entry = len(early_tfs) >= 1 and not aggregate_late_risk
    aggregate_extension = max((_safe_float(v.get("ema21_distance_atr"), 99) for v in entry_tfs),
                              default=_safe_float(main.get("ema21_distance_atr"), 99))
    candidate = "WAIT"
    mature_buy = bull >= 44 and edge >= 8 and buy_agreement >= 0.25 and not mature_buy_veto
    early_buy = (bull >= 34 and edge >= 5 and early_buy_weight >= 0.10
                 and buy_agreement >= 0.10 and not early_buy_veto)
    if (mature_buy or early_buy) and not buy_veto and not aggregate_late_risk and bull > bear and edge > 0:
        candidate = "BUY"
    elif bear >= 55 and edge <= -15 and sell_agreement >= 0.45 and not sell_veto and bear > bull:
        candidate = "SELL"
    agreement = buy_agreement if candidate == "BUY" else sell_agreement if candidate == "SELL" else max(buy_agreement, sell_agreement)
    agreement_score = _clamp(agreement*100)
    strength = _clamp(sum(weights[k]*_safe_float(tfs[k]["strength"], 50) for k in tfs)
                      + (8 if agreement >= 0.70 else 3 if agreement >= 0.55 else 0))
    confidence = _clamp(50 + abs(edge)*0.70 + max(0, agreement_score-50)*0.22
                        + (5 if main.get("adx", 0) >= 25 else 0))
    if candidate == "BUY":
        reasons = list(dict.fromkeys(reason for k in ("15m","1H","4H","1D","1W") if k in tfs
                                     for reason in (tfs[k].get("reasons_buy") or [])))[:8]
    elif candidate == "SELL":
        reasons = list(dict.fromkeys(reason for k in ("15m","1H","4H","1D","1W") if k in tfs
                                     for reason in (tfs[k].get("reasons_sell") or [])))[:8]
    else: reasons = ["شرایط هم‌زمان برای ورود کافی نیست"]
    out = dict(main)
    out.update({"symbol":norm_symbol(symbol),"signal_candidate":candidate,
        "signal_score":_clamp(50+abs(edge)*1.15),"strength":strength,"probability":confidence,
        "reasons_buy":reasons if candidate == "BUY" else [],"reasons_sell":reasons if candidate == "SELL" else [],
        "reasons":reasons,"mtf":tfs,"mtf_agreement":agreement_score,
        "bull_weight":bull,"bear_weight":bear,"buy_agreement":buy_agreement*100,"sell_agreement":sell_agreement*100,
        "early_entry":bool(candidate == "BUY" and early_buy and not mature_buy and aggregate_early_entry),
        "entry_stage":"EARLY" if candidate == "BUY" and early_buy and not mature_buy and aggregate_early_entry else "CONFIRMED" if candidate == "BUY" and not aggregate_late_risk else "WAIT",
        "late_move_risk":aggregate_late_risk,"ema21_distance_atr":aggregate_extension,
        "early_timeframes":len(early_tfs),"execution_timeframes":len(entry_tfs),
        "early_buy_weight":early_buy_weight*100,
        "data_source":"Nobitex OHLCV professional multi-timeframe (USDT)",
        "history_points":sum(v["history_points"] for v in tfs.values())})
    if candidate == "WAIT":
        agg = []
        for tf_name in ("15m","1H","4H","1D"):
            v = tfs.get(tf_name)
            if not v: continue
            for b in (v.get("signal_blockers") or [])[:2]: agg.append(f"{tf_name}: {b}")
        if trend4 not in bullish_regime and structure4 in ("BEARISH",): agg.append(f"رژیم 4H: {trend4}/{structure4}")
        if aggregate_late_risk: agg.append("کشیدگی قیمت از EMA21 در چند تایم‌فریم")
        out["signal_blockers"] = list(dict.fromkeys(agg))[:6]
    try:
        hist_1h = await nobitex_candles(symbol, "1H", 240)
        out["backtest"] = walk_forward_backtest(hist_1h["close"] if hist_1h is not None and "close" in hist_1h else [], horizon=6)
    except Exception as e:
        log.warning("backtest history unavailable %s: %s", symbol, e)
        out["backtest"] = {"available":False,"reason":"کندل تاریخی کافی نبود"}
    try:
        prompt_analysis = await asyncio.wait_for(_universal_crypto_prompt_analysis(s, tfs), timeout=35)
        out["prompt_analysis"] = prompt_analysis
        secondary_candidate = prompt_analysis.get("candidate", "WAIT")
        out["secondary_strategy_candidate"] = secondary_candidate
        out["secondary_strategy_agrees"] = bool(out.get("signal_candidate") in ("BUY","SELL")
            and secondary_candidate == out.get("signal_candidate"))
        if (out.get("signal_candidate") in ("BUY","SELL") and secondary_candidate in ("BUY","SELL")
                and secondary_candidate != out.get("signal_candidate")):
            out["signal_candidate"] = "WAIT"
            out["reasons"] = list(out.get("reasons") or []) + ["تعارض جهت بین موتورها؛ سیگنال متوقف شد"]
            out["reasons_buy"] = []; out["reasons_sell"] = []
        elif out.get("signal_candidate") in ("BUY","SELL") and out["secondary_strategy_agrees"]:
            out["signal_score"] = min(100.0, _safe_float(out.get("signal_score"))+3.0)
        secondary_backtest = prompt_analysis.get("backtest")
        if secondary_backtest and secondary_backtest.get("available"): out["backtest"] = secondary_backtest
    except Exception as e:
        log.exception("Universal overlay failed %s: %s", s, e)
        out["prompt_analysis"] = {"data_complete":False,"missing":["دریافت داده"]}
        out["secondary_strategy_candidate"] = "UNAVAILABLE"; out["secondary_strategy_agrees"] = False
        out["data_quality_warning"] = "استراتژی مستقل در دسترس نبود."
    exec_tf = tfs.get("1H") or main
    entry_price = _safe_float(exec_tf.get("price"), _safe_float(out.get("price")))
    atr_exec = max(_safe_float(exec_tf.get("atr")), entry_price*0.0001) if entry_price > 0 else 0.0
    support_exec = _safe_float(exec_tf.get("support")); resistance_exec = _safe_float(exec_tf.get("resistance"))
    out["entry_price"] = entry_price; out["execution_timeframe"] = "1H"; out["risk_pct"] = 0.0
    if out.get("signal_candidate") == "BUY" and entry_price > 0 and atr_exec > 0:
        base_stop = entry_price - 1.5*atr_exec
        if 0 < support_exec < entry_price and (entry_price - support_exec) <= 2.5*atr_exec:
            stop = min(base_stop, support_exec - 0.10*atr_exec)
        else: stop = base_stop
        risk = entry_price - stop; risk_pct = risk/entry_price*100 if entry_price else 0.0
        if risk <= 0 or risk_pct < 0.20 or risk_pct > 6.0:
            out["signal_candidate"] = "WAIT"
            out["reasons"] = list(out.get("reasons") or []) + ["فاصله SL با نوسان سازگار نیست"]
            out["reasons_buy"] = []
        else:
            out["stop"] = stop; out["targets"] = [entry_price+1.5*risk, entry_price+2.5*risk, entry_price+3.5*risk]
            out["rr"] = 2.5; out["risk_pct"] = risk_pct
    elif out.get("signal_candidate") == "SELL" and entry_price > 0 and atr_exec > 0:
        base_stop = entry_price + 1.5*atr_exec
        if resistance_exec > entry_price and (resistance_exec - entry_price) <= 2.5*atr_exec:
            stop = max(base_stop, resistance_exec + 0.10*atr_exec)
        else: stop = base_stop
        risk = stop - entry_price; risk_pct = risk/entry_price*100 if entry_price else 0.0
        if risk <= 0 or risk_pct < 0.20 or risk_pct > 6.0:
            out["signal_candidate"] = "WAIT"
            out["reasons"] = list(out.get("reasons") or []) + ["فاصله SL با نوسان سازگار نیست"]
            out["reasons_sell"] = []
        else:
            out["stop"] = stop; out["targets"] = [entry_price-1.5*risk, entry_price-2.5*risk, entry_price-3.5*risk]
            out["rr"] = 2.5; out["risk_pct"] = risk_pct
    if out.get("signal_candidate") == "WAIT":
        out["stop"] = 0.0; out["targets"] = [0.0, 0.0, 0.0]; out["rr"] = 0.0; out["entry_stage"] = "WAIT"
    daily_tf = tfs.get("1D", {}); four_hour_tf = tfs.get("4H", {})
    out["market_regime"] = ("BULLISH" if daily_tf.get("trend") in ("BULLISH","BULLISH_WEAK")
        and four_hour_tf.get("trend") in ("BULLISH","BULLISH_WEAK")
        else "BEARISH" if daily_tf.get("trend") in ("BEARISH","BEARISH_WEAK")
        and four_hour_tf.get("trend") in ("BEARISH","BEARISH_WEAK")
        else "MIXED")
    out["data_coverage"] = {tf: int(bar_counts.get(tf, 0)) for tf in bars}
    out["confidence_score"] = _safe_float(out.get("probability"), 50.0)
    out["confidence_calibrated"] = False

    # ═══════════════════ ★ PRO LAYER ★ ═══════════════════
    try:
        exec_df_1h = await nobitex_candles(s, "1H", 240)
        exec_df_4h = await nobitex_candles(s, "4H", 240)
        exec_df_1d = await nobitex_candles(s, "1D", 240)
        btc_1h = await nobitex_candles("BTC", "1H", 240)

        pro_candles = detect_candlestick_patterns(exec_df_1h) if exec_df_1h is not None else []
        pro_patterns = detect_chart_patterns(exec_df_4h) if exec_df_4h is not None else []
        pro_fib = fibonacci_levels(exec_df_1d) if exec_df_1d is not None else {}
        pro_pivots = pivot_point_multi(exec_df_1h) if exec_df_1h is not None else {}
        pro_volume = volume_analysis(exec_df_1h) if exec_df_1h is not None else {}
        pro_sr = cluster_support_resistance(exec_df_4h) if exec_df_4h is not None else {}
        pro_corr = correlation_with_btc(exec_df_1h, btc_1h)

        out["pro"] = {"candles":pro_candles,"patterns":pro_patterns,"fib":pro_fib,
                      "pivots":pro_pivots,"volume":pro_volume,"sr":pro_sr,"correlation_btc":pro_corr}

        confluence = confluence_score(ta=out, candles=pro_candles, patterns=pro_patterns,
            fib=pro_fib, pivots=pro_pivots.get("standard", {}), vol=pro_volume, sr=pro_sr)
        out["confluence"] = confluence

        # Veto: اگر Confluence پایین است، BUY ضعیف رد شود
        if out.get("signal_candidate") == "BUY" and confluence["score"] < 38:
            out["signal_candidate"] = "WAIT"
            out["reasons"] = list(out.get("reasons") or []) + [
                f"❌ Confluence پایین ({confluence['score']}/100)"]
            out["reasons_buy"] = []
            out["stop"] = 0.0; out["targets"] = [0.0, 0.0, 0.0]; out["rr"] = 0.0
            out["entry_stage"] = "WAIT"
        # تقویت: اگر Confluence بالا و WAIT بود، فقط نامزد اضافه می‌شود (سیگنال تغییر نمی‌کند)
        elif out.get("signal_candidate") == "WAIT" and confluence["score"] >= 72:
            out["reasons"] = list(out.get("reasons") or []) + [
                f"👀 Confluence بالا ({confluence['score']}/100) — نامزد ورود زودهنگام"]
        # تقویت BUY تأیید‌شده
        elif out.get("signal_candidate") == "BUY" and confluence["score"] >= 65:
            out["signal_score"] = min(100.0, _safe_float(out.get("signal_score"))+5.0)

        # Position sizing + Risk/Reward Targets
        entry = _safe_float(out.get("entry_price") or out.get("price"))
        stop = _safe_float(out.get("stop"))
        atr_1h = _safe_float((out.get("mtf") or {}).get("1H", {}).get("atr"))
        if out.get("signal_candidate") in ("BUY","SELL") and stop > 0:
            out["position_sizing"] = position_sizing(entry, stop, account_size=1000.0, risk_pct=1.0, atr=atr_1h)
            out["risk_reward_targets"] = risk_reward_targets(entry, stop, atr_1h, direction=out["signal_candidate"])
    except Exception as exc:
        log.exception("PRO layer failed %s: %s", s, exc)
        out["pro"] = {}
        out["confluence"] = {"score":50,"bias":"NEUTRAL","layers":[]}
    # ═══════════════════ END PRO LAYER ═══════════════════

    ob = None
    if out.get("signal_candidate") in ("BUY","SELL"):
        try: ob = await asyncio.wait_for(nobitex_orderbook_metrics(s), timeout=8)
        except Exception as exc: log.warning("Orderbook unavailable %s: %s", s, exc)
    out["orderbook"] = ob
    if ob:
        imbalance = _safe_float(ob.get("imbalance")); spread = _safe_float(ob.get("spread_pct"))
        if spread > 0.80:
            out["signal_candidate"] = "WAIT"; out["stop"] = 0.0; out["targets"] = [0.0, 0.0, 0.0]; out["rr"] = 0.0
            out["reasons"] = list(out.get("reasons") or []) + ["اسپرد اردربوک زیاد است"]
        elif out.get("signal_candidate") == "BUY" and imbalance < -0.55:
            out["signal_candidate"] = "WAIT"; out["stop"] = 0.0; out["targets"] = [0.0, 0.0, 0.0]; out["rr"] = 0.0
            out["reasons_buy"] = []; out["reasons"] = list(out.get("reasons") or []) + ["فشار فروش غالب"]
        elif out.get("signal_candidate") == "SELL" and imbalance > 0.55:
            out["signal_candidate"] = "WAIT"; out["stop"] = 0.0; out["targets"] = [0.0, 0.0, 0.0]; out["rr"] = 0.0
            out["reasons_sell"] = []; out["reasons"] = list(out.get("reasons") or []) + ["فشار خرید غالب"]
    if out.get("signal_candidate") == "WAIT":
        out["stop"] = 0.0; out["targets"] = [0.0, 0.0, 0.0]; out["rr"] = 0.0; out["entry_stage"] = "WAIT"

    ANALYSIS_CACHE.set(cache_key_a, out)
    return out

# ═════════ SIGNAL CONFIRMATION ═════════
def _timeframe_bucket(timeframe):
    tf_seconds = {"5m":300,"15m":900,"1H":3600,"4H":14400,"1D":86400,"1W":604800}.get(timeframe, 3600)
    return f"{timeframe}:{int(time.time() // tf_seconds)}"

def confirm_signal(symbol, candidate, price, timeframe=None, signal_score=None):
    timeframe = timeframe or SIGNAL_CONFIRM_TIMEFRAME
    if candidate == "WAIT":
        with db() as c: c.execute("DELETE FROM signal_state WHERE symbol=?", (symbol,))
        return "WAIT", False, 0
    observation_key = _timeframe_bucket(timeframe); iso_now = now_iso()
    fast_track = (candidate in ("BUY","SELL") and _safe_float(signal_score) >= SIGNAL_FAST_TRACK_SCORE)
    required = 1 if fast_track else SIGNAL_CONFIRMATIONS_REQUIRED
    with db() as c:
        c.execute("BEGIN IMMEDIATE")
        row = c.execute("SELECT * FROM signal_state WHERE symbol=?", (symbol,)).fetchone()
        if row and row["candidate"] == candidate:
            confirmations = int(row["confirmations"])
            if row["last_candidate_at"] != observation_key: confirmations = min(required, confirmations+1)
        else: confirmations = 1
        c.execute("""INSERT INTO signal_state(symbol,candidate,confirmations,last_candidate_at,last_price,updated_at)
            VALUES(?,?,?,?,?,?) ON CONFLICT(symbol) DO UPDATE SET
            candidate=excluded.candidate,confirmations=excluded.confirmations,
            last_candidate_at=excluded.last_candidate_at,last_price=excluded.last_price,updated_at=excluded.updated_at""",
            (symbol, candidate, confirmations, observation_key, float(price), iso_now))
    confirmed = confirmations >= required
    return (candidate if confirmed else "WAIT"), confirmed, confirmations

def confirm_market_alert(symbol, candidate, price, observation_key):
    now = now_iso()
    with db() as c:
        c.execute("BEGIN IMMEDIATE")
        if candidate == "WAIT":
            c.execute("DELETE FROM market_alert_state WHERE symbol=?", (symbol,))
            return False, 0, None
        row = c.execute("SELECT * FROM market_alert_state WHERE symbol=?", (symbol,)).fetchone()
        if row and row["candidate"] == candidate:
            cycle_id = row["cycle_id"] or row["last_observation_key"] or observation_key
            if row["last_observation_key"] == observation_key: confirmations = int(row["confirmations"])
            else: confirmations = min(SIGNAL_CONFIRMATIONS_REQUIRED, int(row["confirmations"])+1)
        else: confirmations = 1; cycle_id = observation_key
        c.execute("""INSERT INTO market_alert_state(symbol,candidate,confirmations,last_observation_key,last_price,updated_at,cycle_id)
            VALUES(?,?,?,?,?,?,?) ON CONFLICT(symbol) DO UPDATE SET
            candidate=excluded.candidate,confirmations=excluded.confirmations,
            last_observation_key=excluded.last_observation_key,last_price=excluded.last_price,
            updated_at=excluded.updated_at,cycle_id=excluded.cycle_id""",
            (symbol, candidate, confirmations, observation_key, float(price), now, cycle_id))
    return confirmations >= SIGNAL_CONFIRMATIONS_REQUIRED, confirmations, cycle_id

async def crypto_market_context(symbol):
    sym = norm_symbol(symbol); rows = await market_universe()
    x = next((r for r in rows if r.get("symbol") == sym), None)
    if not x: return None
    return {"price":_safe_float(x.get("current_price")),"market_cap":0,"volume_24h":_safe_float(x.get("total_volume")),
            "rank":int(x.get("market_cap_rank") or 0),"change_24h":_safe_float(x.get("price_change_percentage_24h_in_currency")),
            "change_7d":_safe_float(x.get("price_change_percentage_7d_in_currency")),
            "change_30d":_safe_float(x.get("price_change_percentage_30d_in_currency")),
            "circulating_supply":0,"max_supply":0,"source":"Nobitex"}

async def analyze(symbol, coin_id=None):
    s = norm_symbol(symbol)
    cache_key_a = ("analyze", s, coin_id or COINS.get(s) or s)
    cached = ANALYSIS_CACHE.get(cache_key_a, ANALYSIS_CACHE_SECONDS)
    if cached is not None: return cached
    if s not in ("GOLD18","XAU"):
        result = await professional_crypto_analysis(s)
        if result:
            confirmed_signal, confirmed, confirmations = confirm_signal(s, result["signal_candidate"], result["price"],
                SIGNAL_CONFIRM_TIMEFRAME, signal_score=result.get("signal_score"))
            result["signal"] = confirmed_signal; result["confirmed"] = confirmed; result["confirmations"] = confirmations
            try: result["market_context"] = await asyncio.wait_for(crypto_market_context(s), timeout=10)
            except Exception as e: log.warning("market context unavailable %s: %s", s, e); result["market_context"] = None
            ANALYSIS_CACHE.set(cache_key_a, result)
            return result
    data = await asset_data(s, coin_id=coin_id)
    if not data: return None
    if s in ("GOLD18","XAU") and len(data[1]) < GOLD_MIN_HISTORY_POINTS:
        return {"symbol":s,"price":float(data[1].iloc[-1]),"insufficient_history":True,
                "history_points":len(data[1]),"signal":"WAIT"}
    result = technical_analysis(data[0], data[1], data[2])
    if not result: return None
    confirmed_signal, confirmed, confirmations = confirm_signal(s, result["signal_candidate"], result["price"],
        SIGNAL_CONFIRM_TIMEFRAME, signal_score=result.get("signal_score"))
    result["signal"] = confirmed_signal; result["confirmed"] = confirmed; result["confirmations"] = confirmations
    if s in ("GOLD18","XAU"):
        result["backtest"] = walk_forward_backtest(data[1], horizon=6, fee_pct=0.05)
        result["backtest_source"] = "saved TGJU price snapshots (close-only)"
    ANALYSIS_CACHE.set(cache_key_a, result)
    return result

def signal_fa(s):
    return {"BUY":"🟢 خرید","SELL":"🔴 فروش","WAIT":"🟡 انتظار"}.get(s, s)

def _market_context_text(ctx):
    if not ctx: return "📊 آمار بازار: در دسترس نیست.\n"
    def money(v):
        v = _safe_float(v)
        if v >= 1_000_000_000: return f"{v/1_000_000_000:.2f} میلیارد USDT"
        if v >= 1_000_000: return f"{v/1_000_000:.2f} میلیون USDT"
        if v >= 1_000: return f"{v/1_000:.2f} هزار USDT"
        return f"{v:.2f} USDT"
    rank = f"#{ctx['rank']}" if ctx.get("rank") else "نامشخص"
    return ("🌐 <b>نمای بازار نوبیتکس</b>\n"
        f"رتبه نقدشوندگی: {rank} | حجم ۲۴س: {money(ctx.get('volume_24h'))}\n"
        f"تغییر: ۲۴س {ctx.get('change_24h', 0):+.2f}% | ۷روز {ctx.get('change_7d', 0):+.2f}% | ۳۰روز {ctx.get('change_30d', 0):+.2f}%\n")

# ═══════════════════════════════════════════════════════════════
# ★ analysis_text با PRO BLOCK ★
# ═══════════════════════════════════════════════════════════════
def analysis_text(a):
    if not a: return "❌ اطلاعات بازار در دسترس نیست."
    if a.get("insufficient_history"):
        return (f"📊 <b>داشبورد تحلیل {escape(a['symbol'])}</b>\n\n"
                f"💰 قیمت فعلی: <b>{_format_price(a['symbol'], a['price'])}</b>\n"
                f"📚 تاریخچه: {a['history_points']}/{GOLD_MIN_HISTORY_POINTS} نقطه لازم\n\n"
                "⏳ برای محاسبه اندیکاتورها تاریخچه کافی جمع نشده.")
    trend_fa = {"BULLISH":"صعودی قوی","BULLISH_WEAK":"صعودی ضعیف",
                "BEARISH":"نزولی قوی","BEARISH_WEAK":"نزولی ضعیف","NEUTRAL":"خنثی"}.get(a["trend"], a["trend"])
    source = a.get("data_source") or ("TGJU (close-only)" if a["symbol"] in ("GOLD18","XAU") else "Nobitex OHLCV")
    is_close_only = a["symbol"] in ("GOLD18","XAU") or "close-only" in source
    adx_label = "ADX≈" if is_close_only else "ADX"
    candle_note = ("⏱ داده TGJU نقطه‌ای (کندل OHLC نیست)\n" if a["symbol"] in ("GOLD18","XAU")
                   else "⏱ کندل‌های نوبیتکس چند تایم‌فریم (نمای اصلی 4H)\n")

    mtf = a.get("mtf") or {}
    mtf_text = ""
    if mtf:
        tf_labels = {"5m":"۵دقیقه","15m":"۱۵دقیقه","1H":"۱ساعت","4H":"۴ساعت","1D":"روزانه","1W":"هفتگی"}
        tf_lines = []
        for tf in ("5m","15m","1H","4H","1D","1W"):
            item = mtf.get(tf)
            if not item: tf_lines.append(f"• {tf_labels[tf]}: داده ناکافی"); continue
            tr = {"BULLISH":"صعودی قوی","BULLISH_WEAK":"صعودی ضعیف","BEARISH":"نزولی قوی",
                  "BEARISH_WEAK":"نزولی ضعیف","NEUTRAL":"خنثی"}.get(item.get("trend"), "?")
            sig = {"BUY":"خرید","SELL":"فروش","WAIT":"انتظار"}.get(item.get("signal_candidate"), "انتظار")
            tf_lines.append(f"• {tf_labels[tf]}: {tr} | RSI {item.get('rsi', 0):.1f} | {sig}")
        mtf_text = "🕒 <b>تأیید چندتایم‌فریمی</b>\n" + "\n".join(tf_lines) + "\n\n"

    # ═══════════════ PRO BLOCK ═══════════════
    pro = a.get("pro") or {}
    conf = a.get("confluence") or {}
    pro_text = ""
    if conf:
        emoji = {"STRONG_BULLISH":"🚀","BULLISH":"📈","NEUTRAL":"➖","BEARISH":"📉","STRONG_BEARISH":"⚠️"}.get(conf.get("bias"),"➖")
        pro_text = f"\n🧭 <b>Confluence: {conf.get('score',50)}/100</b> {emoji} {conf.get('bias','NEUTRAL')}\n"
        for layer in (conf.get("layers") or [])[:5]:
            bar = "█"*int(layer["score"]/10) + "░"*(10-int(layer["score"]/10))
            pro_text += f"  {layer['layer']}: <code>{bar}</code> {layer['score']:.0f}\n"
        pro_text += "\n"
    candles = pro.get("candles") or []
    if candles:
        pro_text += "🕯 <b>الگوهای کندلی:</b> " + " | ".join(f"{c['name_fa']}" for c in candles[:3]) + "\n"
    patterns = pro.get("patterns") or []
    if patterns:
        pro_text += "📐 <b>الگوهای چارت:</b> " + " | ".join(f"{p['name_fa']}" for p in patterns[:3]) + "\n"
    fib = pro.get("fib") or {}
    if fib and fib.get("nearest"):
        nr = fib["nearest"]
        pro_text += f"🌀 <b>فیبوناچی:</b> نزدیک‌ترین سطح {nr['ratio']:.3f} @ {_format_price(a['symbol'], nr['value'])} (فاصله {nr['distance_pct']:.2f}%)\n"
    vol = pro.get("volume") or {}
    if vol:
        vsa_fa = {"BUYING_CLIMAX":"💥 اوج خرید","SELLING_CLIMAX":"💥 اوج فروش",
                  "NO_DEMAND":"🚫 بدون تقاضا","NO_SUPPLY":"🚫 بدون عرضه","NONE":"عادی"}.get(vol.get("vsa","NONE"),"")
        pro_text += f"📊 <b>حجم:</b> {vol.get('verdict','NEUTRAL')} | VSA: {vsa_fa} | {vol.get('volume_ratio',1):.2f}×\n"
        if vol.get("obv_divergence") != "NONE":
            pro_text += f"  🔀 واگرایی OBV: <b>{vol['obv_divergence']}</b>\n"
    corr = pro.get("correlation_btc")
    if corr:
        pro_text += f"🔗 <b>همبستگی BTC:</b> {corr['correlation']:+.2f} — {corr['verdict']}\n"
    sr = pro.get("sr") or {}
    if sr.get("supports") or sr.get("resistances"):
        pro_text += "🎯 <b>سطوح کلیدی:</b>\n"
        for s in (sr.get("supports") or [])[:2]:
            pro_text += f"  🟢 حمایت: {_format_price(a['symbol'], s['level'])} ({s['touches']}×)\n"
        for r in (sr.get("resistances") or [])[:2]:
            pro_text += f"  🔴 مقاومت: {_format_price(a['symbol'], r['level'])} ({r['touches']}×)\n"
    pro_text += "\n"
    # ═══════════════ END PRO BLOCK ═══════════════

    ema200_text = (_format_price(a["symbol"], a["ema200"])
                   if a.get("ema200_available", a.get("ema200") is not None) and a.get("ema200") is not None
                   else "داده کافی نیست")
    price = _safe_float(a.get("price")); support = _safe_float(a.get("support"))
    resistance = _safe_float(a.get("resistance")); atr = _safe_float(a.get("atr"))
    trend = a.get("trend", "NEUTRAL"); stop = _safe_float(a.get("stop"))
    targets = list(a.get("targets") or [])
    if price > 0:
        if trend in ("BULLISH","BULLISH_WEAK"):
            if stop <= 0 or stop >= price:
                stop = min(support, price-1.5*atr) if support > 0 and atr > 0 else price-max(1.5*atr, price*0.02)
            risk = max(price-stop, 0.0)
            target1 = resistance if resistance > price else price + 1.5*risk
            target2 = max(target1, price + 2.5*risk); target3 = max(target2, price + 3.5*risk)
        elif trend in ("BEARISH","BEARISH_WEAK"):
            if stop <= price:
                stop = max(resistance, price+1.5*atr) if resistance > price and atr > 0 else price+max(1.5*atr, price*0.02)
            risk = max(stop-price, 0.0)
            target1 = support if 0 < support < price else price - 1.5*risk
            target2 = min(target1, price - 2.5*risk); target3 = min(target2, price - 3.5*risk)
        else:
            risk = max(1.5*atr, price*0.02); stop = price - risk
            target1, target2, target3 = price + 1.5*risk, price + 2.5*risk, price + 3.5*risk
        if len(targets) >= 3 and _safe_float(targets[0]) > 0 and a.get("signal_candidate") in ("BUY","SELL"):
            target1, target2, target3 = [_safe_float(x) for x in targets[:3]]
    else: stop = target1 = target2 = target3 = 0.0
    level_text = ("🎯 <b>سطوح مهم</b>\n"
        f"🧱 حمایت: <b>{_format_price(a['symbol'], support)}</b> | مقاومت: <b>{_format_price(a['symbol'], resistance)}</b>\n"
        f"🛑 SL مرجع: <b>{_format_price(a['symbol'], stop)}</b>\n"
        f"🎯 T1: <b>{_format_price(a['symbol'], target1)}</b> | T2: <b>{_format_price(a['symbol'], target2)}</b> | T3: <b>{_format_price(a['symbol'], target3)}</b>\n"
        "ℹ️ سطوح تخمینی هستند.\n\n" if price > 0 else "")
    mtf_agreement_line = f"🧭 هم‌جهتی MTF: <b>{a.get('mtf_agreement', 0):.0f}%</b>\n" if mtf else ""
    return (f"📊 <b>داشبورد تحلیل {escape(a['symbol'])}</b>\n\n"
        f"💰 قیمت: <b>{_format_price(a['symbol'], a['price'])}</b>\n"
        f"📈 روند: <b>{trend_fa}</b>\n\n"
        + mtf_text + pro_text
        + f"EMA9: {_format_price(a['symbol'], a['ema9'])} | EMA21: {_format_price(a['symbol'], a['ema21'])}\n"
        + f"EMA50: {_format_price(a['symbol'], a['ema50'])} | EMA200: {ema200_text}\n"
        + f"RSI14: <b>{a['rsi']:.1f}</b> | {adx_label}: <b>{a['adx']:.1f}</b>\n"
        + f"MACD: {a['macd']:.5f} | Hist: {a['macd_hist']:+.5f}\n"
        + f"Bollinger: <b>{a['bb_position']:.1f}%</b> | ATR: {_format_price(a['symbol'], a['atr'])} ({a['atr_pct']:.2f}%)\n"
        + level_text
        + f"مومنتوم: {a.get('r1', 0):+.2f}% / {a.get('r6', 0):+.2f}% / {a.get('r24', 0):+.2f}% / {a.get('r72', 0):+.2f}%\n"
        + f"{candle_note}\n"
        + f"💪 <b>قدرت تکنیکال: {a['strength']:.0f}%</b>\n" + mtf_agreement_line
        + f"📚 داده: {a['history_points']} | منبع: {escape(source)}\n"
        + (f"📚 اردربوک: عدم‌تعادل {a['orderbook']['imbalance']*100:+.1f}% | اسپرد {a['orderbook']['spread_pct']:.3f}%\n" if a.get("orderbook") else "")
        + (f"⚠️ {escape(a['data_quality_warning'])}\n" if a.get("data_quality_warning") else "")
        + (_market_context_text(a.get("market_context")) if a["symbol"] not in ("GOLD18","XAU") else "")
        + "\n" + backtest_text(a.get("backtest"), a["symbol"])
        + universal_crypto_prompt_report(a)
        + "📡 برای تصمیم معاملاتی از «سیگنال‌ها» استفاده کنید.")

# ═══════════════════════════════════════════════════════════════
# ★ signal_text با PRO BLOCK ★
# ═══════════════════════════════════════════════════════════════
def signal_text(a):
    if not a: return "❌ سیگنال قابل محاسبه نیست."
    if a.get("insufficient_history"):
        return f"📡 <b>سیگنال {escape(a['symbol'])}</b>\n\n⏳ تاریخچه کافی نیست؛ <b>انتظار</b>."
    status = a.get("signal", "WAIT")
    status_fa = {"BUY":"🟢 خرید تأییدشده","SELL":"🔴 فروش تأییدشده","WAIT":"🟡 انتظار"}.get(status, status)
    candidate = a.get("signal_candidate", "WAIT")
    reasons = a.get("reasons_buy") if candidate == "BUY" else a.get("reasons_sell") if candidate == "SELL" else []
    blockers = a.get("signal_blockers") or []
    conf = a.get("confluence") or {}
    pro = a.get("pro") or {}
    ps = a.get("position_sizing") or {}
    direction_note = "خرید" if candidate == "BUY" else "فروش" if candidate == "SELL" else "انتظار"
    setup = "🟢" if status == "BUY" else "🔴" if status == "SELL" else "🟡"

    lines = [f"📡 <b>سیگنال حرفه‌ای {escape(a['symbol'])}</b>", "",
        f"{setup} وضعیت: <b>{status_fa}</b>",
        f"🔎 کاندیدا: <b>{signal_fa(candidate)}</b>",
        f"🎯 امتیاز سیگنال: <b>{a['signal_score']:.0f}%</b>",
        f"🧠 شاخص اطمینان (کالیبره‌نشده): <b>{a['probability']:.0f}/100</b>",
        f"🔁 تأیید متوالی: <b>{a['confirmations']}/{SIGNAL_CONFIRMATIONS_REQUIRED}</b> ({SIGNAL_CONFIRM_TIMEFRAME})",
        f"💪 قدرت تکنیکال: <b>{a['strength']:.0f}%</b>",
        f"📈 روند: <b>{a['trend']}</b> | رژیم: <b>{a.get('market_regime', 'MIXED')}</b> | RSI: <b>{a['rsi']:.1f}</b> | ADX: <b>{a['adx']:.1f}</b>"]

    # ═══════════════ PRO BLOCK ═══════════════
    if conf:
        emoji = {"STRONG_BULLISH":"🚀","BULLISH":"📈","NEUTRAL":"➖","BEARISH":"📉","STRONG_BEARISH":"⚠️"}.get(conf.get("bias"),"➖")
        lines.append(f"🧭 <b>Confluence: {conf.get('score', 0)}/100</b> {emoji} {conf.get('bias', 'NEUTRAL')}")
        for layer in (conf.get("layers") or [])[:6]:
            bar = "█"*int(layer["score"]/10) + "░"*(10-int(layer["score"]/10))
            lines.append(f"  • {layer['layer']}: <code>{bar}</code> {layer['score']:.0f}")
        lines.append("")
    candles = pro.get("candles") or []
    if candles:
        lines.append("🕯 <b>الگوهای کندلی فعال:</b>")
        for c in candles[:3]:
            icon = "🟢" if c["bias"]=="BULLISH" else "🔴" if c["bias"]=="BEARISH" else "⚪"
            lines.append(f"  {icon} {c['name_fa']} — {c['desc']}")
        lines.append("")
    patterns = pro.get("patterns") or []
    if patterns:
        lines.append("📐 <b>الگوهای چارت:</b>")
        for p in patterns[:3]:
            icon = "🟢" if p["bias"]=="BULLISH" else "🔴" if p["bias"]=="BEARISH" else "⚪"
            lines.append(f"  {icon} {p['name_fa']} ({p['strength']}%) — {p['desc']}")
        lines.append("")
    fib = pro.get("fib") or {}
    if fib and fib.get("nearest"):
        nr = fib["nearest"]
        lines.append(f"🌀 فیبوناچی: سطح <b>{nr['ratio']:.3f}</b> @ {_format_price(a['symbol'], nr['value'])} (فاصله {nr['distance_pct']:.2f}%)")
        lines.append("")
    vol = pro.get("volume") or {}
    if vol:
        vsa_fa = {"BUYING_CLIMAX":"💥 اوج خرید","SELLING_CLIMAX":"💥 اوج فروش",
                  "NO_DEMAND":"🚫 بدون تقاضا","NO_SUPPLY":"🚫 بدون عرضه","NONE":"عادی"}.get(vol.get("vsa","NONE"),"")
        lines.append(f"📊 حجم: {vol.get('verdict','NEUTRAL')} | VSA: {vsa_fa} | {vol.get('volume_ratio',1):.2f}×")
        if vol.get("obv_divergence") != "NONE":
            lines.append(f"  🔀 واگرایی OBV: <b>{vol['obv_divergence']}</b>")
        lines.append("")
    corr = pro.get("correlation_btc")
    if corr:
        lines.append(f"🔗 همبستگی BTC: {corr['correlation']:+.2f} ({corr['verdict']})")
        lines.append("")
    sr = pro.get("sr") or {}
    if sr.get("supports") or sr.get("resistances"):
        lines.append("🎯 <b>سطوح کلیدی:</b>")
        for s in (sr.get("supports") or [])[:2]:
            lines.append(f"  🟢 حمایت: {_format_price(a['symbol'], s['level'])} ({s['touches']} برخورد)")
        for r in (sr.get("resistances") or [])[:2]:
            lines.append(f"  🔴 مقاومت: {_format_price(a['symbol'], r['level'])} ({r['touches']} برخورد)")
        lines.append("")
    # ═══════════════ END PRO BLOCK ═══════════════

    if a.get("orderbook"):
        lines.append(f"📚 اردربوک: عدم‌تعادل {a['orderbook']['imbalance']*100:+.1f}% | اسپرد {a['orderbook']['spread_pct']:.3f}%")
    if reasons:
        lines.append(f"\n🧩 منطق {direction_note}:")
        for r in reasons[:6]: lines.append(f"  • {escape(str(r))}")
    if status == "WAIT" and blockers:
        lines.append("\n🚧 <b>موانع ورود:</b>")
        for b in blockers[:5]: lines.append(f"  • {escape(str(b))}")
    if status in ("BUY","SELL") and a.get("stop", 0) > 0:
        lines.append("\n💰 <b>پلن معاملاتی:</b>")
        lines.append(f"  ورود: <b>{_format_price(a['symbol'], a.get('entry_price', a['price']))}</b>")
        lines.append(f"  🛑 SL: <b>{_format_price(a['symbol'], a['stop'])}</b>")
        targets = a.get("targets") or []
        for i, t in enumerate(targets[:3], 1):
            if _safe_float(t) > 0:
                lines.append(f"  🎯 TP{i}: <b>{_format_price(a['symbol'], t)}</b>")
        if a.get("rr"): lines.append(f"  ⚖️ R/R: <b>1:{a['rr']:.2f}</b>")
        if a.get("risk_pct"): lines.append(f"  📏 ریسک: <b>{a['risk_pct']:.2f}%</b>")
    if ps:
        lines.append("\n📏 <b>سایز پوزیشن (سرمایه ۱۰۰۰$, ریسک ۱٪):</b>")
        lines.append(f"  مقدار: <b>{ps['quantity']:.6f}</b>")
        lines.append(f"  ارزش: <b>{ps['position_value']:.2f} USDT</b>")
        lines.append(f"  حداکثر ضرر: <b>{ps['max_loss']:.2f} USDT</b>")
        lines.append(f"  ریسک هر واحد: {ps['risk_pct_per_unit']:.2f}%")
    lines.append("\n" + backtest_text(a.get("backtest"), a["symbol"]))
    lines.append(universal_crypto_prompt_report(a))
    lines.append("⚠️ خروجی مدل است؛ سود قطعی نیست.")
    return "\n".join(lines)

# ═════════ SHORT TERM / ALERT SCAN ═════════
def _short_term_scan_metrics(x, ta):
    price = _safe_float(x.get("current_price"))
    if price <= 0: return None
    ch1 = _safe_float(x.get("price_change_percentage_1h_in_currency"))
    ch24 = _safe_float(x.get("price_change_percentage_24h_in_currency"))
    ch7 = _safe_float(x.get("price_change_percentage_7d_in_currency"))
    ch14 = _safe_float(x.get("price_change_percentage_14d_in_currency"))
    volume = _safe_float(x.get("total_volume"))
    rank = int(x.get("liquidity_rank") or x.get("market_cap_rank") or 99999)
    drawdown_250d = _safe_float(x.get("drawdown_250d_pct"))
    turnover = _clamp(_safe_float(x.get("liquidity_score"), 0.0), 0.0, 1.0)
    spark = ((x.get("sparkline_in_7d") or {}).get("price") or [])
    volatility = _safe_float(x.get("realized_volatility_1h"), 0.0)
    if volatility <= 0 and len(spark) >= 24:
        ps = pd.Series(spark, dtype=float).replace([float("inf"), float("-inf")], float('nan')).dropna()
        rets = ps.pct_change().dropna()*100
        if len(rets) >= 12: volatility = float(rets.tail(168).std())
    score = 50.0; reasons = []
    score += _clamp(ch1*2.0, -8, 8) + _clamp(ch24*0.55, -10, 10)
    score += _clamp(ch7*0.35, -8, 8) + _clamp(ch14*0.15, -4, 4)
    if ch1 > 0 and ch24 > 0 and ch7 > 0: score += 5; reasons.append("مومنتوم چندبازه‌ای مثبت")
    if ch24 > 10: score -= 10; reasons.append("رشد ۲۴س زیاد")
    elif ch24 > 6: score -= 5
    if ch7 > 35: score -= 10; reasons.append("رشد ۷روزه زیاد")
    elif ch7 > 20: score -= 5
    if turnover >= 0.25: score += 8; reasons.append("نقدشوندگی برتر")
    elif turnover >= 0.10: score += 5
    elif turnover < 0.02: score -= 8
    if -25 <= drawdown_250d <= -5: score += 4
    elif drawdown_250d < -60: score -= 4
    elif drawdown_250d > -3: score -= 3
    strength = float(ta.get("strength", 50)) if ta else 50.0
    if ta:
        trend = ta.get("trend"); rsi = _safe_float(ta.get("rsi"), 50)
        adx = _safe_float(ta.get("adx")); mhist = _safe_float(ta.get("macd_hist"))
        e9 = _safe_float(ta.get("ema9")); e21 = _safe_float(ta.get("ema21")); e50 = _safe_float(ta.get("ema50"))
        if trend == "BULLISH": score += 7; reasons.append("روند صعودی")
        elif trend == "BULLISH_WEAK": score += 7
        elif trend in ("BEARISH","BEARISH_WEAK"): score -= 8; reasons.append("روند نزولی")
        if 52 <= rsi <= 68: score += 6
        elif rsi > 75: score -= 6
        elif rsi < 35: score -= 3
        if mhist > 0: score += 5
        if adx >= 25: score += 4
        if e9 > e21 > e50: score += 3
        if ta.get("early_entry"): score += 8; reasons.append("ورود زودهنگام نزدیک EMA21")
        if ta.get("late_move_risk") or _safe_float(ta.get("ema21_distance_atr"), 99) > 1.50:
            score -= 22; reasons.append("خرید تعقیبی ممنوع")
    if 0.5 <= volatility <= 3.0: score += 4
    elif volatility > 6: score -= 6
    score = _clamp(score)
    if V2_ENABLED: score = v2_apply_adaptive_score(score, ta)
    probability = _clamp(50 + (score-50)*0.78 + min(8, max(0, turnover*20)))
    setup = "قوی" if score >= 75 and probability >= 68 else "مناسب" if score >= 65 and probability >= 58 else "تحت نظر" if score >= 55 else "ضعیف"
    if volatility > 6 or (ta and _safe_float(ta.get("rsi"), 50) > 78): risk = "زیاد"
    elif rank > 20: risk = "زیاد"
    elif volatility > 3.5: risk = "متوسط"
    else: risk = "کنترل‌شده"
    return {"score":score,"probability":probability,"strength":strength,"setup":setup,"risk":risk,
            "reasons":reasons[:5],"volatility":volatility,"turnover":turnover,"liquidity_score":turnover,
            "drawdown_250d":drawdown_250d,"volume_24h_usdt":_safe_float(x.get("volume_24h_usdt", volume)),
            "rank":rank,"price":price,"ch1":ch1,"ch24":ch24,"ch7":ch7,"ch14":ch14,"ta":ta}

async def _btc_market_status(rows):
    ta = await professional_crypto_analysis("BTC")
    if not ta: return {"ok": False}
    btc = next((x for x in rows if str(x.get("id") or "").lower() == "bitcoin"
                or str(x.get("symbol") or "").upper() == "BTC"), None)
    if not btc: return {"ok": False}
    ch1 = _safe_float(btc.get("price_change_percentage_1h_in_currency"))
    ch24 = _safe_float(btc.get("price_change_percentage_24h_in_currency"))
    ch7 = _safe_float(btc.get("price_change_percentage_7d_in_currency"))
    trend = ta.get("trend"); rsi = _safe_float(ta.get("rsi"), 50)
    strength = _safe_float(ta.get("strength"), 0); cand = ta.get("signal_candidate")
    adx = _safe_float(ta.get("adx"), 0)
    btc_bullish = cand == "BUY" or (strength >= 65 and trend in ("BULLISH","BULLISH_WEAK") and adx >= 20)
    macro_ok = ch1 >= -0.5 and ch24 >= -1.0 and ch7 >= -3.0
    ok = btc_bullish and macro_ok and rsi < 72 and cand != "SELL"
    return {"ok":ok,"ch1":ch1,"ch24":ch24,"ch7":ch7,"rsi":rsi,"trend":trend,
            "strength":strength,"candidate":cand,"adx":adx}

def _alert_candidate_ok(item, btc_metrics):
    m = item.get("m") or {}; ta = m.get("ta") or {}
    score = _safe_float(m.get("score")); strength = _safe_float(m.get("strength"))
    probability = _safe_float(m.get("probability")); trend = ta.get("trend")
    turnover = _safe_float(m.get("turnover")); risk = m.get("risk")
    ch1 = _safe_float(m.get("ch1")); ch24 = _safe_float(m.get("ch24")); ch7 = _safe_float(m.get("ch7"))
    candidate = str(ta.get("signal_candidate") or "WAIT"); signal_score = _safe_float(ta.get("signal_score"))
    rr = _safe_float(ta.get("rr")); adx = _safe_float(ta.get("adx"), 0); rsi = _safe_float(ta.get("rsi"), 50)
    early_entry = bool(ta.get("early_entry")); structure = str(ta.get("structure") or "UNKNOWN")
    extension = _safe_float(ta.get("ema21_distance_atr"), 99)
    if candidate != "BUY": return False
    if trend not in ("BULLISH","BULLISH_WEAK","NEUTRAL","BEARISH_WEAK"): return False
    if structure == "BEARISH" and not early_entry: return False
    volatility = _safe_float(m.get("volatility")); rank = int(m.get("rank") or 99999)
    if volatility > 9.0 or rank > 25: return False
    if ch24 < -6.0 or ch7 < -16.0: return False
    if ch24 > 15.0 or ch7 > 38.0 or ch1 > 8.0: return False
    if extension > (2.35 if early_entry else 2.60): return False
    if rsi >= 81: return False
    if turnover < max(0.005, ALERT_MIN_TURNOVER): return False
    if adx < (9 if early_entry else max(11, ADX_MIN_TREND-5)): return False
    if rr < max(1.20, MIN_RR_RATIO-0.15): return False
    if signal_score < (38 if early_entry else 42): return False
    if early_entry:
        if score < max(58, ALERT_OPPORTUNITY_MIN-6): return False
        if strength < max(44, ALERT_STRENGTH_MIN-6): return False
        if probability < max(44, ALERT_PROBABILITY_MIN-6): return False
        if not (35 <= rsi <= 75): return False
        if structure not in ("BULLISH","TRANSITION","NEUTRAL","UNKNOWN"): return False
    else:
        if score < ALERT_OPPORTUNITY_MIN: return False
        if strength < ALERT_STRENGTH_MIN: return False
        if probability < ALERT_PROBABILITY_MIN: return False
        if not (ALERT_RSI_MIN <= rsi <= ALERT_RSI_MAX): return False
        if trend not in ("BULLISH","BULLISH_WEAK","NEUTRAL"): return False
        if structure not in ("BULLISH","TRANSITION","NEUTRAL"): return False
    btc_headwind = bool(btc_metrics and not btc_metrics.get("ok"))
    if btc_headwind:
        btc_trend = str(btc_metrics.get("trend") or "")
        btc_change_24 = _safe_float(btc_metrics.get("ch24"))
        btc_change_7 = _safe_float(btc_metrics.get("ch7"))
        severe_btc = (btc_metrics.get("candidate") == "SELL"
            or (btc_trend in ("BEARISH","BEARISH_WEAK")
                and (btc_change_24 <= -3.0 or btc_change_7 <= -6.0)))
        if severe_btc:
            if not (score >= 82 and strength >= 64 and signal_score >= 58 and ch24 > 0 and ch7 > -2): return False
        else:
            if score < ALERT_OPPORTUNITY_MIN + 2 or strength < ALERT_STRENGTH_MIN + 1: return False
    weighted = (score*0.35 + strength*0.25 + probability*0.15 + signal_score*0.15 + min(100, rr*30)*0.10)
    return weighted >= (49 if early_entry else 53)

async def _market_alert_scan():
    rows = await market_universe()
    if not rows: return [], None, None
    bucket = int(time.time() // max(300, ALERT_INTERVAL_SECONDS))
    scan_observation_key = f"market:{bucket}"
    btc_status = await _btc_market_status(rows)
    rough = []
    for x in rows:
        price = _safe_float(x.get("current_price")); volume = _safe_float(x.get("total_volume"))
        if (price <= 0 or volume <= 0 or x.get("price_change_percentage_1h_in_currency") is None
                or x.get("price_change_percentage_7d_in_currency") is None): continue
        ch1 = _safe_float(x.get("price_change_percentage_1h_in_currency"))
        ch24 = _safe_float(x.get("price_change_percentage_24h_in_currency"))
        ch7 = _safe_float(x.get("price_change_percentage_7d_in_currency"))
        turnover = _clamp(_safe_float(x.get("liquidity_score"), 0.0), 0.0, 1.0)
        rough_score = 50 + _clamp(ch1*1.10, -4, 4) + _clamp(ch24*0.10, -3, 3) + _clamp(ch7*0.035, -3, 3)
        rough_score += _clamp((turnover-0.05)*45, -5, 6)
        if 0.15 <= ch1 <= 2.5: rough_score += 4
        if -2.0 <= ch24 <= 4.5: rough_score += 4
        if -5.0 <= ch7 <= 12.0: rough_score += 4
        if ch1 > 3.0: rough_score -= 10
        if ch24 > 8.0: rough_score -= 14
        if ch24 > 12.0: rough_score -= 10
        if ch7 > 22.0: rough_score -= 12
        if ch7 > 35.0: rough_score -= 10
        if ch24 < -12.0: rough_score -= 5
        if ch7 < -25.0: rough_score -= 5
        rough.append((rough_score, x))
    rough.sort(key=lambda z: z[0], reverse=True)
    candidates = rough[:MARKET_SCAN_DEEP]
    result = []
    async def deep_alert_one(x):
        try: return x, await professional_crypto_analysis(norm_symbol(x.get("symbol") or ""))
        except Exception: return x, None
    deep_results = await asyncio.gather(*(deep_alert_one(x) for _, x in candidates), return_exceptions=True)
    for item in deep_results:
        if isinstance(item, Exception): continue
        x, ta = item
        if not ta: continue
        m = _short_term_scan_metrics(x, ta)
        if not m: continue
        result.append({"id":x.get("id"),"symbol":norm_symbol(x.get("symbol") or ""),
            "name":x.get("name") or norm_symbol(x.get("symbol") or ""),
            "image":x.get("image"),"market_cap":_safe_float(x.get("market_cap")),
            "volume":_safe_float(x.get("total_volume")),"m":m})
    result.sort(key=lambda z: _safe_float((z.get("m") or {}).get("score")), reverse=True)
    return result, btc_status, scan_observation_key
  # ═════════ KEYBOARDS ═════════
def main_kb(uid):
    rows = [r[:] for r in MAIN_MENU]
    if not is_admin(uid):
        rows = [r for r in rows if r != ["👨‍💼 پنل مدیریت"]]
        sub = active_subscription(uid); has_access = sub is not None
        has_paid = bool(sub and sub["source"] != "trial" and sub["plan"] != TRIAL_PLAN)
        locked = {"📊 تحلیل تکنیکال":not has_access,"🤖 معاملات هوشمند":not has_paid,
                  "📡 سیگنال معاملاتی":not has_paid,"🔔 هشدارهای هوشمند":not has_paid,
                  "📈 عملکرد استراتژی":not has_paid}
        rows = [[label + (" 🔒" if locked.get(label, False) else "") for label in row] for row in rows]
    return ReplyKeyboardMarkup(rows, resize_keyboard=True, one_time_keyboard=False,
                               input_field_placeholder="یک بخش را انتخاب کنید…")

def admin_kb():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("📊 داشبورد آماری", callback_data="adm:stats"),
         InlineKeyboardButton("👥 کاربران", callback_data="adm:users:0")],
        [InlineKeyboardButton("💳 پرداخت‌ها", callback_data="adm:payments"),
         InlineKeyboardButton("📢 ارسال همگانی", callback_data="adm:broadcast")],
        [InlineKeyboardButton("📨 پشتیبانی", callback_data="adm:support"),
         InlineKeyboardButton("✉️ پیام مستقیم", callback_data="adm:message")],
        [InlineKeyboardButton("🛡 مدیریت دسترسی", callback_data="adm:block")],
        [InlineKeyboardButton("🗄 وضعیت دیتابیس", callback_data="adm:db")]])

def watchlist_selector_keyboard(rows, prefix):
    buttons = []
    for r in rows:
        label = r["symbol"]
        if r["asset_type"] == "gold": label += " — طلای جهانی"
        elif r["asset_type"] == "gold18": label += " — طلای ۱۸ عیار"
        buttons.append([InlineKeyboardButton(label, callback_data=f"{prefix}:{r['asset_type']}:{r['symbol']}")])
    return InlineKeyboardMarkup(buttons)

# ═════════ WATCHLIST ═════════
def _repair_watchlist_table():
    stamp = now_iso()
    with db() as c:
        info = c.execute("PRAGMA table_info(watchlist)").fetchall()
        if not info:
            c.execute("""CREATE TABLE IF NOT EXISTS watchlist(user_id INTEGER NOT NULL,symbol TEXT NOT NULL,
                asset_type TEXT NOT NULL,created_at TEXT NOT NULL,asset_key TEXT DEFAULT '',
                PRIMARY KEY(user_id,symbol,asset_type))"""); return
        names = {r[1] for r in info}
        if {"user_id","symbol","asset_type","created_at"}.issubset(names):
            if "asset_key" in names: c.execute("UPDATE watchlist SET asset_key=upper(symbol) WHERE asset_key IS NULL OR asset_key=''")
            return
        legacy = f"watchlist_legacy_{int(time.time())}"
        c.execute("DROP INDEX IF EXISTS idx_watch_asset")
        c.execute(f'ALTER TABLE watchlist RENAME TO "{legacy}"')
        c.execute("""CREATE TABLE watchlist(user_id INTEGER NOT NULL,symbol TEXT NOT NULL,
            asset_type TEXT NOT NULL,created_at TEXT NOT NULL,asset_key TEXT DEFAULT '',
            PRIMARY KEY(user_id,symbol,asset_type))""")
        old_names = {r[1] for r in info}
        if "user_id" in old_names:
            sym_expr = "symbol" if "symbol" in old_names else ("asset_key" if "asset_key" in old_names else "''")
            type_expr = "asset_type" if "asset_type" in old_names else "'crypto'"
            c.execute(f"""INSERT OR IGNORE INTO watchlist(user_id,symbol,asset_type,created_at,asset_key)
                SELECT user_id,upper(COALESCE(NULLIF({sym_expr},''),'')),
                COALESCE({type_expr},'crypto'),?,
                upper(COALESCE(NULLIF({sym_expr},''),'')) FROM "{legacy}"
                WHERE user_id IS NOT NULL AND COALESCE({sym_expr},'') <> ''""", (stamp,))
        c.execute("CREATE INDEX IF NOT EXISTS idx_watch_asset ON watchlist(asset_type,symbol)")
        log.warning("WATCHLIST NORMALIZED; legacy=%s", legacy)

def add_watch(uid, symbol, atype, asset_key=None):
    uid = int(uid); s = norm_symbol(symbol); atype = str(atype or asset_type(s))
    stamp = now_iso(); asset_key = (asset_key or s).strip()
    def _insert_once():
        with db() as c:
            c.execute("""INSERT OR IGNORE INTO users(user_id,username,first_name,created_at,last_seen)
                VALUES(?,?,?,?,?)""", (uid, "", "", stamp, stamp))
            existing = c.execute("SELECT asset_key FROM watchlist WHERE user_id=? AND symbol=? AND asset_type=? LIMIT 1",
                                (uid, s, atype)).fetchone()
            if existing:
                if asset_key and asset_key != s and existing["asset_key"] != asset_key:
                    c.execute("UPDATE watchlist SET asset_key=? WHERE user_id=? AND symbol=? AND asset_type=?",
                              (asset_key, uid, s, atype))
                return True
            n = int(c.execute("SELECT COUNT(*) AS n FROM watchlist WHERE user_id=?", (uid,)).fetchone()["n"] or 0)
            if n >= MAX_WATCHLIST: return False
            c.execute("""INSERT OR IGNORE INTO watchlist(user_id,symbol,asset_type,created_at,asset_key)
                VALUES(?,?,?,?,?)""", (uid, s, atype, stamp, asset_key))
            return c.execute("SELECT 1 FROM watchlist WHERE user_id=? AND symbol=? AND asset_type=? LIMIT 1",
                            (uid, s, atype)).fetchone() is not None
    try: return _insert_once()
    except Exception as e:
        log.exception("WATCHLIST INSERT ERROR: %s", e)
        try: _repair_watchlist_table(); return _insert_once()
        except Exception: return False

def remove_watch(uid, symbol, atype):
    with db() as c:
        c.execute("DELETE FROM watchlist WHERE user_id=? AND symbol=? AND asset_type=?",
                  (uid, norm_symbol(symbol), atype))

def user_assets(uid, atype=None):
    uid = int(uid)
    with db() as c:
        if atype: rows = c.execute("""SELECT user_id,symbol,asset_type,created_at,asset_key
            FROM watchlist WHERE user_id=? AND asset_type=? ORDER BY created_at ASC, symbol ASC""",
            (uid, atype)).fetchall()
        else: rows = c.execute("""SELECT user_id,symbol,asset_type,created_at,asset_key
            FROM watchlist WHERE user_id=? ORDER BY created_at ASC, symbol ASC""", (uid,)).fetchall()
        return rows

def user_has_asset(uid, symbol, atype):
    with db() as c:
        return c.execute("SELECT 1 FROM watchlist WHERE user_id=? AND symbol=? AND asset_type=?",
                        (uid, norm_symbol(symbol), atype)).fetchone() is not None

def user_asset_key(uid, symbol, atype):
    with db() as c:
        row = c.execute("SELECT asset_key FROM watchlist WHERE user_id=? AND symbol=? AND asset_type=? LIMIT 1",
                       (int(uid), norm_symbol(symbol), str(atype))).fetchone()
    return str(row["asset_key"] or "").strip() if row else None

# ═════════ BASIC COMMANDS ═════════
async def start(update, context):
    ensure_user(update.effective_user); uid = update.effective_user.id
    if is_blocked(uid): await update.message.reply_text("🚫 دسترسی شما محدود شده."); return
    await update.message.reply_text(
        "🤖 به ربات تحلیلگر MARKET AI v21.1 Pro خوش آمدید.\n\n"
        "📊 تحلیل هوشمند رمزارز + طلای جهانی + طلای ۱۸ عیار\n\n"
        "✨ نسخه حرفه‌ای با موتور چندتایم‌فریمی و امتیازدهی متوازن:\n"
        "• 🕯 الگوهای کندلی\n• 📐 الگوهای چارت کلاسیک\n• 🌀 فیبوناچی و پیوت\n"
        "• 📊 VSA و واگرایی OBV\n• 🔗 همبستگی BTC\n• 🎯 خوشه‌بندی S/R\n"
        "• 🧭 Confluence Score\n• 📏 Position Sizing\n\n"
        "🎁 تست رایگان ۵ روزه از دکمه «🎁 تست رایگان» در منو.\n\n"
        "⚙️ روش استفاده:\n1️⃣ دارایی را به واچ‌لیست اضافه کنید\n"
        "2️⃣ از بخش تحلیل بررسی کامل بگیرید\n3️⃣ از بخش سیگنال‌ها وضعیت را ببینید\n\n"
        "⚠️ ابزار تحلیل و تصمیم‌یار است، معامله خودکار انجام نمی‌دهد.",
        reply_markup=main_kb(uid))

async def help_text(update, context):
    support = SUPPORT_USERNAME or "پشتیبان"
    if not support.startswith("@") and support != "پشتیبان": support = "@" + support
    await update.message.reply_text(
        "ℹ️ <b>راهنمای MARKET AI v21.1 Pro</b>\n\n"
        "۱) <b>افزودن دارایی</b> — از «🪙 افزودن دارایی» نماد را وارد کنید (BTC, ZEC, XAU, GOLD18)\n\n"
        "۲) <b>قیمت لحظه‌ای</b> — رایگان و بدون اشتراک\n\n"
        "۳) <b>تحلیل تکنیکال</b> — داشبورد کامل شامل:\n"
        "  • Confluence Score (۹ لایه)\n  • الگوهای کندلی و چارت\n"
        "  • فیبوناچی و پیوت\n  • VSA و واگرایی OBV\n  • همبستگی BTC\n"
        "  • خوشه‌بندی S/R\n  • MTF تأیید\n\n"
        "۴) <b>سیگنال معاملاتی</b> — فرصت‌های خرید زودهنگام و تأییدشده\n"
        "  • ورود، حد ضرر، اهداف، R/R و مدیریت ریسک\n"
        "  • فیلتر نقدشوندگی، جلوگیری از تعقیب رشد شارپی و بررسی BTC\n\n"
        "۵) <b>معاملات هوشمند</b> — پایش خودکار واچ‌لیست با هشدار ورود/خروج\n\n"
        "۶) <b>تست رایگان / خرید اشتراک</b>\n\n"
        "۷) <b>پشتیبانی</b> — " + support + "\n\n"
        "⚠️ تحلیل مدل است؛ سود قطعی نیست.",
        parse_mode=ParseMode.HTML)

async def add_asset_prompt(update, context):
    for k in ("support_mode","chat_room","payment_plan","admin_reply_to","admin_mode","message_target"):
        context.user_data.pop(k, None)
    context.user_data["awaiting_asset"] = "add"
    await update.message.reply_text(
        "➕ <b>افزودن دارایی</b>\n\n"
        "نمونه: BTC، ZEC، ETH، XAU، GOLD18\n"
        "برای لغو /cancel", parse_mode=ParseMode.HTML)

async def process_add_asset(update, context, text):
    uid = update.effective_user.id
    text = (text or "").strip()
    if not text: await update.message.reply_text("❌ نماد خالی است."); return
    try:
        s = norm_symbol(text)
        if s in ("XAU","GOLD18"):
            at = asset_type(s)
            if not add_watch(uid, s, at):
                await update.message.reply_text("⚠️ سقف واچ‌لیست یا خطای ذخیره."); return
            label = "طلای جهانی XAU" if s == "XAU" else "طلای ۱۸ عیار ایران"
            await update.message.reply_text(f"✅ <b>{label}</b> اضافه شد.", parse_mode=ParseMode.HTML); return
        res = await crypto_search(text)
        if not res: await update.message.reply_text(f"❌ <b>{escape(text)}</b> پیدا نشد.", parse_mode=ParseMode.HTML); return
        if len(res) == 1:
            sym, coin_id, name = res[0]
            if not add_watch(uid, sym, "crypto", asset_key=coin_id):
                await update.message.reply_text("⚠️ سقف واچ‌لیست یا خطای ذخیره."); return
            await update.message.reply_text(f"✅ <b>{escape(sym)}</b> اضافه شد.\nنام: {escape(name)}", parse_mode=ParseMode.HTML); return
        buttons = [[InlineKeyboardButton(f"{sym} — {name}", callback_data=f"pick:{cid}:{norm_symbol(sym)}")] for sym, cid, name in res[:10]]
        await update.message.reply_text("🔎 چند دارایی پیدا شد:", reply_markup=InlineKeyboardMarkup(buttons))
    except Exception: log.exception("add asset"); await update.message.reply_text("⚠️ انجام نشد.")

async def watchlist_menu(update, context):
    rows = user_assets(update.effective_user.id)
    if not rows: await update.message.reply_text("📋 واچ‌لیست خالی است."); return
    lines, buttons = [], []
    for r in rows:
        label = r["symbol"] + " — " + ("طلای جهانی" if r["asset_type"] == "gold"
                                      else "طلای ۱۸ عیار" if r["asset_type"] == "gold18" else "رمز ارز")
        lines.append("• " + label)
        buttons.append([InlineKeyboardButton(f"❌ حذف {r['symbol']}", callback_data=f"wl:del:{r['asset_type']}:{r['symbol']}")])
    await update.message.reply_text("📋 <b>واچ‌لیست شما</b>\n\n" + "\n".join(lines),
        parse_mode=ParseMode.HTML, reply_markup=InlineKeyboardMarkup(buttons))

async def live_price_menu(update, context):
    rows = user_assets(update.effective_user.id)
    if not rows: await update.message.reply_text("📋 واچ‌لیست خالی است."); return
    buttons = [[InlineKeyboardButton(f"💰 {r['symbol']}", callback_data=f"price:{r['asset_type']}:{r['symbol']}")] for r in rows]
    await update.message.reply_text("💰 <b>قیمت لحظه‌ای</b>",
        parse_mode=ParseMode.HTML, reply_markup=InlineKeyboardMarkup(buttons))

async def selected_price_callback(update, context):
    q = update.callback_query; await q.answer("دریافت قیمت...")
    try:
        parts = q.data.split(":", 3); _, at, s = parts[:3]; coin_id = parts[3] if len(parts) > 3 else None
        s = norm_symbol(s)
        if not user_has_asset(q.from_user.id, s, at):
            await q.message.reply_text("❌ این دارایی در واچ‌لیست نیست."); return
        coin_id = coin_id or user_asset_key(q.from_user.id, s, at)
        item = await current_price(s, coin_id=coin_id)
        await q.message.reply_text(format_live_price(item), parse_mode=ParseMode.HTML)
    except Exception: log.exception("price callback"); await q.message.reply_text("⚠️ انجام نشد.")

async def analysis_prompt(update, context):
    uid = update.effective_user.id
    if not has_analysis_access(uid): await update.message.reply_text("🔒 تحلیل فقط برای مشترکین فعال."); return
    rows = user_assets(uid)
    if not rows: await update.message.reply_text("📋 واچ‌لیست خالی است."); return
    await update.message.reply_text("📊 <b>انتخاب دارایی</b>", parse_mode=ParseMode.HTML,
        reply_markup=watchlist_selector_keyboard(rows, "analysis"))

async def signals_menu(update, context):
    uid = update.effective_user.id
    if not has_paid_subscription(uid):
        await update.message.reply_text("🔒 سیگنال معاملاتی فقط با اشتراک پولی.\n\n«💳 خرید اشتراک» را انتخاب کنید.",
            reply_markup=main_kb(uid)); return
    msg = await update.message.reply_text(
        "🔎 <b>اسکن بازار برای سیگنال خرید تأییدشده</b>\n\n"
        "بازارهای تتری نوبیتکس بر اساس نقدشوندگی غربال می‌شوند؛ ورود زودهنگام و ورود پس از اصلاح بررسی می‌شود و رشد شارپی بدون نقطه ورود مناسب حذف می‌شود.\n"
        "⏳ در حال بررسی...", parse_mode=ParseMode.HTML)
    try:
        opportunities, btc_status, observation_key = await asyncio.wait_for(_market_alert_scan(), timeout=90)
        if not opportunities:
            await msg.edit_text("🟡 <b>در این نوبت سیگنال خرید تأییدشده‌ای پیدا نشد.</b>\n\n"
                "این به معنی توقف موتور نیست؛ بازار در هر چرخه دوباره بررسی می‌شود.\n"
                "شرایط ورود شامل مومنتوم، ساختار قیمت، نقدشوندگی، فاصله مناسب حدضرر و تأیید دومرحله‌ای است.\n"
                "برای دیدن وضعیت هر دارایی، از «تحلیل تکنیکال» و «واچ‌لیست» استفاده کنید.",
                parse_mode=ParseMode.HTML); return
        buy_items = []
        for item in opportunities:
            if not item.get("m") or not (item.get("m") or {}).get("ta"): continue
            if not _alert_candidate_ok(item, btc_status): continue
            m = item["m"]
            confirmed, confirmations, cycle_id = confirm_market_alert(item["symbol"], "BUY", m.get("price", 0), observation_key)
            m.update({"confirmed":confirmed,"confirmations":confirmations,"cycle_id":cycle_id,
                      "signal":"BUY" if confirmed else "WAIT"})
            if confirmed: buy_items.append(item)
        buy_items.sort(key=lambda x: (_safe_float((x.get("m") or {}).get("score")),
                                      _safe_float((x.get("m") or {}).get("strength")),
                                      _safe_float((x.get("m") or {}).get("probability"))), reverse=True)
        ranked = buy_items[:5]
        if not ranked:
            lines = ["🟡 <b>هنوز سیگنال خرید نهایی نشده است.</b>",
                     f"تأیید لازم: {SIGNAL_CONFIRMATIONS_REQUIRED} مشاهده مستقل | بازه بررسی: {ALERT_INTERVAL_SECONDS//60} دقیقه", ""]
            if buy_items:
                lines.append("🟠 <b>نامزدهای در انتظار تأیید دوم:</b>")
                for item in buy_items[:4]:
                    m=item.get("m") or {}; ta=m.get("ta") or {}
                    lines.append(f"• <b>{escape(item.get('symbol','?'))}</b> | امتیاز { _safe_float(m.get('score')):.0f} | RSI {_safe_float(ta.get('rsi'),50):.1f} | تأیید {int(m.get('confirmations',0))}/{SIGNAL_CONFIRMATIONS_REQUIRED}")
            else:
                near=sorted(opportunities,key=lambda z:_safe_float((z.get('m') or {}).get('score')),reverse=True)[:3]
                lines.append("<b>نزدیک‌ترین نامزدها و علت عدم ورود:</b>")
                for item in near:
                    m=item.get("m") or {}; ta=m.get("ta") or {}
                    reasons=list(ta.get("signal_blockers") or [])
                    if ta.get("signal_candidate")!="BUY":
                        reasons=(reasons or list(ta.get("reasons") or []))[:2]
                    else:
                        reasons=(reasons or ["یکی از فیلترهای ریسک، نقدشوندگی یا کیفیت ورود کامل نشده"])[:2]
                    lines.append(f"• <b>{escape(item.get('symbol','?'))}</b> — {escape('؛ '.join(map(str,reasons)))}")
            lines.append("\nبازار در چرخه بعدی دوباره بررسی می‌شود؛ برای دیدن جزئیات هر دارایی از «تحلیل تکنیکال» استفاده کنید.")
            await msg.edit_text("\n".join(lines), parse_mode=ParseMode.HTML); return
        lines = ["🟢 <b>سیگنال‌های خرید تأییدشده</b>",
                 f"تعداد: <b>{len(buy_items)}</b> | نمایش: <b>{len(ranked)}</b>", ""]
        lines.append("₿ BTC: " + ("مساعد" if btc_status and btc_status.get("ok") else "نامطمئن")); lines.append("")
        keyboard_buttons = []
        for idx, item in enumerate(ranked, 1):
            m = item.get("m") or {}; ta = m.get("ta") or {}
            sym = norm_symbol(item.get("symbol") or ""); conf = ta.get("confluence") or {}
            lines.append(f"{idx}. 🟢 <b>{escape(sym)}</b> — <b>خرید تأییدشده</b>\n"
                f"   قیمت: <b>{_format_price(sym, m.get('price', 0))}</b>\n"
                f"   امتیاز فرصت: {_safe_float(m.get('score')):.0f}% | قدرت: {_safe_float(m.get('strength')):.0f}%\n"
                f"   Confluence: {conf.get('score', 50)}/100 | RSI: {_safe_float(ta.get('rsi'), 50):.1f}\n"
                f"   تأیید: {int(m.get('confirmations', 0))}/{SIGNAL_CONFIRMATIONS_REQUIRED}\n")
            if sym:
                keyboard_buttons.append([InlineKeyboardButton(f"📊 تحلیل {sym}", callback_data=f"op:analysis:{sym}"),
                                          InlineKeyboardButton(f"📡 جزئیات {sym}", callback_data=f"op:signal:{sym}")])
        lines.append("⚠️ سود تضمین‌شده نیست.")
        await msg.edit_text("\n".join(lines), parse_mode=ParseMode.HTML,
                            reply_markup=InlineKeyboardMarkup(keyboard_buttons) if keyboard_buttons else None)
    except asyncio.TimeoutError:
        await msg.edit_text("⏳ اسکن بیش از ۹۰ ثانیه طول کشید.", parse_mode=ParseMode.HTML)
    except Exception:
        log.exception("signals scan")
        try: await msg.edit_text("⚠️ اسکن کامل نشد.", parse_mode=ParseMode.HTML)
        except Exception: pass

# ═════════ SUBSCRIPTIONS ═════════
async def buy_menu(update, context):
    buttons = [[InlineKeyboardButton(f"{d} روز — {a:,} تومان", callback_data=f"plan:{p}")] for p, (d, a) in PLANS.items()]
    await update.message.reply_text("💳 پلن اشتراک را انتخاب کنید.",
        reply_markup=InlineKeyboardMarkup(buttons))

async def trial_menu(update, context):
    uid = update.effective_user.id
    if is_blocked(uid) and not is_admin(uid):
        await update.message.reply_text("🚫 دسترسی شما محدود شده."); return
    if has_used_trial(uid):
        await update.message.reply_text("ℹ️ تست رایگان قبلاً استفاده شده."); return
    if active_subscription(uid):
        await update.message.reply_text("ℹ️ اشتراک فعال دارید."); return
    await update.message.reply_text(
        "🎁 <b>تست رایگان ۵ روزه</b>\n\nیک‌بار برای هر حساب. شامل تحلیل تکنیکال.",
        parse_mode=ParseMode.HTML,
        reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🚀 فعال‌سازی", callback_data="trial:start")]]))

async def _check_trial_memberships(bot, uid):
    rows = trial_channel_rows(); missing = []; failed = False
    for row in rows:
        try:
            member = await bot.get_chat_member(chat_id=row["chat"], user_id=uid)
            status = getattr(member, "status", "")
            if status not in {"creator","administrator","member"}: missing.append(row["label"])
        except Exception: log.exception("Trial check failed %s", row["chat"]); failed = True; missing.append(row["label"])
    return not missing and not failed, missing, failed

async def _activate_trial_and_reply(q, uid):
    ok, detail = start_free_trial(uid)
    if ok:
        await q.message.reply_text(
            f"🎉 <b>دوره {TRIAL_DAYS} روزه فعال شد!</b>\n\n📅 پایان: <b>{format_dt(detail)}</b>",
            parse_mode=ParseMode.HTML, reply_markup=main_kb(uid))
    elif detail == "used": await q.message.reply_text("ℹ️ قبلاً استفاده شده.")
    else: await q.message.reply_text("ℹ️ اشتراک فعال دارید.")

async def trial_callback(update, context):
    q = update.callback_query; await q.answer()
    uid = q.from_user.id; ensure_user(q.from_user)
    if is_blocked(uid): await q.message.reply_text("🚫 دسترسی محدود."); return
    if not TRIAL_ENABLED: await q.message.reply_text("🎁 غیرفعال."); return
    if has_used_trial(uid): await q.message.reply_text("ℹ️ قبلاً استفاده شده."); return
    if active_subscription(uid): await q.message.reply_text("ℹ️ اشتراک فعال دارید."); return
    rows = trial_channel_rows()
    if not rows:
        await q.message.reply_text("⚠️ کانال‌ها تنظیم نشده."); return
    buttons = []
    for i, row in enumerate(rows, 1):
        if row["link"]: buttons.append([InlineKeyboardButton(f"📢 {row['label']}", url=row["link"])])
        else: buttons.append([InlineKeyboardButton(f"📢 {row['label']}", callback_data="trial:check")])
    buttons.append([InlineKeyboardButton("✅ بررسی عضویت", callback_data="trial:check")])
    await q.message.reply_text(f"🎁 <b>دوره {TRIAL_DAYS} روزه</b>\n\nعضو کانال‌ها شوید و بررسی بزنید.",
        parse_mode=ParseMode.HTML, reply_markup=InlineKeyboardMarkup(buttons))

async def trial_check_callback(update, context):
    q = update.callback_query; await q.answer()
    uid = q.from_user.id; ensure_user(q.from_user)
    if is_blocked(uid): await q.message.reply_text("🚫 دسترسی محدود."); return
    if not TRIAL_ENABLED: await q.message.reply_text("🎁 غیرفعال."); return
    if has_used_trial(uid): await q.message.reply_text("ℹ️ قبلاً استفاده شده."); return
    if active_subscription(uid): await q.message.reply_text("ℹ️ اشتراک فعال دارید."); return
    if not TRIAL_CHANNELS: await q.message.reply_text("⚠️ کانال تنظیم نشده."); return
    all_joined, missing, failed = await _check_trial_memberships(context.bot, uid)
    if not all_joined:
        extra = "\n⚠️ بررسی بعضی کانال‌ها ناموفق. ربات باید ادمین باشد." if failed else ""
        await q.message.reply_text(f"❌ تأیید نشد.\nموارد: {', '.join(missing)}{extra}"); return
    await _activate_trial_and_reply(q, uid)

async def status_menu(update, context):
    uid = update.effective_user.id; s = active_subscription(uid)
    if not s:
        trial_note = "تست رایگان قبلاً استفاده شده." if has_used_trial(uid) else "برای تست رایگان از منو."
        await update.message.reply_text("👤 اشتراک فعالی نیست.\n" + trial_note, reply_markup=main_kb(uid)); return
    trial = s["source"] == "trial" or s["plan"] == TRIAL_PLAN
    label = "دوره آزمایشی" if trial else f"اشتراک پولی — {s['days']} روزه"
    await update.message.reply_text(
        f"👤 <b>وضعیت اشتراک</b>\n\nنوع: {label}\nشروع: {format_dt(s['start_at'])}\n"
        f"پایان: {format_dt(s['end_at'])}\nوضعیت: 🟢 فعال",
        parse_mode=ParseMode.HTML, reply_markup=main_kb(uid))

async def plan_callback(update, context):
    q = update.callback_query; await q.answer()
    plan = q.data.split(":", 1)[1]
    if plan not in PLANS: await q.message.reply_text("❌ پلن نامعتبر."); return
    days, amount = PLANS[plan]; context.user_data["payment_plan"] = plan
    await q.message.reply_text(f"💳 <b>پلن {days} روزه</b>\n\nمبلغ: <b>{amount:,} تومان</b>\n\n"
        f"شماره کارت:\n<code>{escape(PAYMENT_CARD)}</code>\n\nپس از پرداخت، تصویر رسید را ارسال کنید.",
        parse_mode=ParseMode.HTML)

async def receipt_photo(update, context):
    if not update.message: return
    user = update.effective_user
    if not user: return
    ensure_user(user); uid = user.id
    if is_blocked(uid) and not is_admin(uid):
        await update.message.reply_text("🚫 دسترسی محدود."); return
    plan = context.user_data.get("payment_plan")
    if plan not in PLANS: await update.message.reply_text("ابتدا از «💳 خرید اشتراک» پلن انتخاب کنید."); return
    if not update.message.photo: await update.message.reply_text("❌ تصویر رسید ارسال کنید."); return
    days, amount = PLANS[plan]; fid = update.message.photo[-1].file_id
    with db() as c:
        c.execute("BEGIN IMMEDIATE")
        pending = c.execute("SELECT id FROM payment_requests WHERE user_id=? AND status='pending' ORDER BY id DESC LIMIT 1",
                            (uid,)).fetchone()
        if pending:
            await update.message.reply_text(f"⏳ درخواست {pending['id']} در انتظار بررسی است."); return
        cur = c.execute("""INSERT INTO payment_requests(user_id,plan,days,amount,receipt_file_id,status,created_at)
            VALUES(?,?,?,?,?,?,?)""", (uid, plan, days, amount, fid, "pending", now_iso()))
        pid = cur.lastrowid
    context.user_data.pop("payment_plan", None)
    await update.message.reply_text("✅ رسید دریافت شد؛ پس از بررسی فعال می‌شود.")
    for aid in ADMIN_IDS:
        try:
            await context.bot.send_photo(aid, fid,
                caption=(f"💳 رسید جدید\nکاربر: {uid}\nپلن: {days} روز\nمبلغ: {amount:,} تومان\nشناسه: {pid}"),
                reply_markup=InlineKeyboardMarkup([[
                    InlineKeyboardButton("✅ تایید", callback_data=f"pay:approve:{pid}"),
                    InlineKeyboardButton("❌ رد", callback_data=f"pay:reject:{pid}")]]))
        except Exception: log.exception("payment notify")

# ═════════ SUPPORT ═════════
async def support_prompt(update, context):
    context.user_data["support_mode"] = True
    await update.message.reply_text("📨 پیام خود را برای پشتیبان بفرستید.\n/cancel برای خروج")

async def save_support(uid, message, mid):
    with db() as c:
        c.execute("""INSERT INTO support_messages(user_id,direction,message,telegram_message_id,created_at)
            VALUES(?,?,?,?,?)""", (uid, "user_to_admin", message, mid, now_iso()))

async def support_media(update, context):
    if not update.message or not context.user_data.get("support_mode"): return
    uid = update.effective_user.id; msg = update.message
    context.user_data["_support_media_handled_id"] = msg.message_id
    markup = InlineKeyboardMarkup([[InlineKeyboardButton("↩️ پاسخ", callback_data=f"sup:reply:{uid}")]])
    try:
        if msg.photo:
            saved = "[عکس]"
            sender = lambda aid: context.bot.send_photo(chat_id=aid, photo=msg.photo[-1].file_id,
                caption=f"📨 پیام پشتیبانی\nکاربر: {uid}", reply_markup=markup)
        elif msg.document:
            saved = "[فایل]"
            sender = lambda aid: context.bot.send_document(chat_id=aid, document=msg.document.file_id,
                caption=f"📨 فایل از کاربر {uid}", reply_markup=markup)
        elif msg.voice:
            saved = "[صدا]"
            sender = lambda aid: context.bot.send_voice(chat_id=aid, voice=msg.voice.file_id,
                caption=f"📨 صدا از کاربر {uid}", reply_markup=markup)
        else: return
        delivered = 0
        for aid in ADMIN_IDS:
            try: await sender(aid); delivered += 1
            except Exception: log.exception("support media admin=%s", aid)
        if not delivered: await msg.reply_text("❌ ارسال نشد."); return
        await save_support(uid, saved, msg.message_id)
        context.user_data["support_mode"] = False
        await msg.reply_text("✅ پیام به پشتیبان ارسال شد.")
    except Exception: log.exception("support media"); await msg.reply_text("❌ انجام نشد.")

async def support_reply_callback(update, context):
    q = update.callback_query
    if not is_admin(q.from_user.id): await q.answer("دسترسی ندارید.", show_alert=True); return
    try:
        uid = int(q.data.rsplit(":", 1)[-1])
        if uid <= 0: raise ValueError("invalid")
    except (TypeError, ValueError): await q.answer("آیدی نامعتبر.", show_alert=True); return
    await q.answer("حالت پاسخ فعال شد.")
    context.user_data["admin_reply_to"] = uid
    await q.message.reply_text(f"✍️ پاسخ به کاربر <code>{uid}</code> — متن را ارسال کنید.", parse_mode=ParseMode.HTML)

async def send_support_reply(update, context, text):
    uid = context.user_data.get("admin_reply_to")
    if not uid: return
    try:
        await context.bot.send_message(uid, f"📨 <b>پاسخ پشتیبان</b>\n\n{escape(text)}", parse_mode=ParseMode.HTML)
        with db() as c:
            c.execute("""INSERT INTO support_messages(user_id,admin_id,direction,message,status,created_at,replied_at)
                VALUES(?,?,?,?,?,?,?)""", (uid, update.effective_user.id, "admin_to_user", text, "closed", now_iso(), now_iso()))
        context.user_data.pop("admin_reply_to", None)
        await update.message.reply_text("✅ پاسخ ارسال شد.")
    except Exception as e:
        log.exception("support reply failed uid=%s", uid)
        await update.message.reply_text(f"❌ ارسال نشد: <code>{escape(str(e))}</code>", parse_mode=ParseMode.HTML)

# ═════════ ALERTS ═════════
async def alerts_menu(update, context):
    uid = update.effective_user.id
    if is_blocked(uid) and not is_admin(uid): await update.message.reply_text("🚫 دسترسی محدود."); return
    if not has_paid_subscription(uid): await update.message.reply_text("🔒 هشدارها برای مشترکین پولی."); return
    with db() as c:
        r = c.execute("SELECT enabled FROM alert_preferences WHERE user_id=?", (uid,)).fetchone()
    enabled = bool(r["enabled"]) if r else True
    await update.message.reply_text("🔔 هشدار سیگنال: " + ("فعال" if enabled else "خاموش"),
        reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔕 خاموش" if enabled else "🔔 روشن", callback_data="alert:toggle")]]))

async def alert_callback(update, context):
    q = update.callback_query; await q.answer()
    uid = q.from_user.id
    if is_blocked(uid) and not is_admin(uid): await q.message.reply_text("🚫 دسترسی محدود."); return
    if not has_paid_subscription(uid): await q.message.reply_text("🔒 فقط مشترکین پولی."); return
    with db() as c:
        r = c.execute("SELECT enabled FROM alert_preferences WHERE user_id=?", (uid,)).fetchone()
        new = 0 if r and r["enabled"] else 1
        c.execute("""INSERT INTO alert_preferences(user_id,enabled,interval_seconds) VALUES(?,?,?)
            ON CONFLICT(user_id) DO UPDATE SET enabled=excluded.enabled""", (uid, new, ALERT_INTERVAL_SECONDS))
    await q.message.edit_text("🔔 هشدار: " + ("فعال" if new else "خاموش"))

# ═════════ SHORT TERM SCAN ═════════
async def short_term_growth_scan():
    global SHORT_TERM_SCAN_CACHE
    now = time.monotonic()
    if SHORT_TERM_SCAN_CACHE and now - SHORT_TERM_SCAN_CACHE[0] < MARKET_SCAN_SECONDS: return SHORT_TERM_SCAN_CACHE[1]
    rows = await market_universe()
    if not rows: return []
    rough = []
    for x in rows:
        price = _safe_float(x.get("current_price")); volume = _safe_float(x.get("total_volume"))
        if price <= 0 or volume <= 0: continue
        ch24 = _safe_float(x.get("price_change_percentage_24h_in_currency"))
        ch7 = _safe_float(x.get("price_change_percentage_7d_in_currency"))
        turnover = _clamp(_safe_float(x.get("liquidity_score"), 0.0), 0.0, 1.0)
        ch1 = _safe_float(x.get("price_change_percentage_1h_in_currency"))
        rough_score = 50 + _clamp(ch1*1.10, -4, 4) + _clamp(ch24*0.10, -3, 3) + _clamp(ch7*0.035, -3, 3)
        rough_score += _clamp((turnover-0.05)*45, -5, 6)
        if 0.15 <= ch1 <= 2.5: rough_score += 4
        if -2.0 <= ch24 <= 4.5: rough_score += 4
        if -5.0 <= ch7 <= 12.0: rough_score += 4
        if ch1 > 3.0: rough_score -= 10
        if ch24 > 8.0: rough_score -= 14
        if ch7 > 22.0: rough_score -= 12
        rough.append((rough_score, x))
    rough.sort(key=lambda z: z[0], reverse=True)
    candidates = rough[:MARKET_SCAN_DEEP]; result = []
    async def deep_one(x):
        try: return x, await professional_crypto_analysis(norm_symbol(x.get("symbol") or ""))
        except Exception: return x, None
    deep_results = await asyncio.gather(*(deep_one(x) for _, x in candidates), return_exceptions=True)
    for item in deep_results:
        if isinstance(item, Exception): continue
        x, ta = item
        if not ta: continue
        m = _short_term_scan_metrics(x, ta)
        if not m: continue
        if (ta.get("late_move_risk") or _safe_float(ta.get("ema21_distance_atr"), 99) > 1.50
                or _safe_float(ta.get("rsi"), 50) >= 72
                or _safe_float(x.get("price_change_percentage_24h_in_currency")) > 8
                or _safe_float(x.get("price_change_percentage_7d_in_currency")) > 22): continue
        result.append({"id":x.get("id"),"symbol":norm_symbol(x.get("symbol") or ""),
            "name":x.get("name") or norm_symbol(x.get("symbol") or ""),
            "m":m})
    result.sort(key=lambda z: (z["m"]["score"], z["m"]["probability"]), reverse=True)
    result = result[:MARKET_SCAN_TOP]
    SHORT_TERM_SCAN_CACHE = (now, result); return result

async def short_term_growth_menu(update, context):
    uid = update.effective_user.id
    if not has_analysis_access(uid): await update.message.reply_text("🔒 مشترکین فعال."); return
    status = await update.message.reply_text("🚀 <b>شکار رشد کوتاه‌مدت</b>\n\nدر حال اسکن...", parse_mode=ParseMode.HTML)
    try:
        items = await asyncio.wait_for(short_term_growth_scan(), timeout=90)
        if not items:
            await status.edit_text("❌ نامزدی پیدا نشد. کمی بعد تلاش کنید."); return
        await status.edit_text("🚀 <b>نامزدهای رشد</b>", parse_mode=ParseMode.HTML)
        for i, item in enumerate(items, 1):
            m = item["m"]; ta = m.get("ta") or {}
            trend = {"BULLISH":"صعودی","BULLISH_WEAK":"صعودی ضعیف","BEARISH":"نزولی",
                     "BEARISH_WEAK":"نزولی ضعیف","NEUTRAL":"خنثی"}.get(ta.get("trend"), "?")
            conf = ta.get("confluence") or {}
            block = (f"<b>{i}. {escape(item['symbol'])}</b>\n"
                f"🎯 امتیاز: <b>{m['score']:.0f}%</b> | وضعیت: {m['setup']}\n"
                f"💪 تکنیکال: {m['strength']:.0f}% | 🧭 Confluence: {conf.get('score', 50)}/100\n"
                f"📈 روند: {trend} | RSI: {_safe_float(ta.get('rsi'), 0):.1f}\n"
                f"⚡ 1h: {m['ch1']:+.2f}% | 24h: {m['ch24']:+.2f}% | 7d: {m['ch7']:+.2f}%\n"
                f"💵 {_format_price(item['symbol'], m['price'])}")
            await update.message.reply_text(block, parse_mode=ParseMode.HTML)
    except asyncio.TimeoutError: await status.edit_text("⏳ اسکن طولانی شد.")
    except Exception: log.exception("short term scan")

async def growth_scan_menu(update, context):
    uid = update.effective_user.id
    if not has_analysis_access(uid): await update.message.reply_text("🔒 مشترکین فعال."); return
    await update.message.reply_text("🔎 در حال اسکن...")
    try:
        items = await asyncio.wait_for(growth_scan(), timeout=90)
        if not items: await update.message.reply_text("❌ داده کافی نیست."); return
        lines = ["🔎 <b>فرصت‌های رشد</b>", ""]
        for i, x in enumerate(items, 1):
            conf = (x.get("confluence") or {}).get("score", 50)
            lines.append(f"<b>{i}. {escape(x['symbol'])}</b> — {escape(x['name'])}\n"
                f"📈 امتیاز: {x['growth_score']:.0f}% | 🧭 Confluence: {conf}/100\n"
                f"24h: {x['ch24']:+.2f}% | 7d: {x['ch7']:+.2f}%\n"
                f"💰 {_format_price(x['symbol'], x['price'])}\n")
        await update.message.reply_text("\n".join(lines), parse_mode=ParseMode.HTML)
    except Exception: log.exception("growth scan")

# ═════════ BUY OPPORTUNITIES ═════════
def _buy_opportunity_text(item):
    m = item.get("m") or {}; ta = m.get("ta") or {}
    symbol = item.get("symbol") or "?"; name = item.get("name") or symbol
    trend_fa = {"BULLISH":"صعودی قوی","BULLISH_WEAK":"صعودی","BEARISH":"نزولی",
                "BEARISH_WEAK":"نزولی ضعیف","NEUTRAL":"خنثی"}.get(ta.get("trend"), "?")
    confirmations = int(m.get("confirmations", 0)); conf = ta.get("confluence") or {}
    return (f"🎯 <b>{escape(symbol)} — {escape(name)}</b>\n"
        f"🟢 <b>{'ورود زودهنگام' if ta.get('entry_stage') == 'EARLY' or ta.get('early_entry') else 'فرصت خرید تأییدشده'}</b>\n"
        f"🔁 تأیید: {confirmations}/{SIGNAL_CONFIRMATIONS_REQUIRED} | 🧭 Confluence: {conf.get('score', 50)}/100\n"
        f"💎 فرصت: <b>{_safe_float(m.get('score')):.0f}%</b> | 💪 تکنیکال: <b>{_safe_float(m.get('strength')):.0f}%</b>\n"
        f"📈 روند: <b>{trend_fa}</b> | RSI: {_safe_float(ta.get('rsi')):.1f} | ADX: {_safe_float(ta.get('adx')):.1f}\n"
        f"🎯 EMA21 فاصله: {_safe_float(ta.get('ema21_distance_atr')):.2f} ATR\n"
        f"💰 قیمت: <b>{_format_price(symbol, _safe_float(m.get('price')))}</b>\n"
        f"🛑 SL: {_format_price(symbol, _safe_float(ta.get('stop')))} | 🎯 TP1: {_format_price(symbol, _safe_float((ta.get('targets') or [0])[0]))}\n"
        f"⚖️ R/R: 1:{_safe_float(ta.get('rr')):.2f} | ⚠️ ریسک: {escape(str(m.get('risk') or '?'))}")

async def _cycle_bottom_and_growth_scan(rows=None):
    rows = rows if rows is not None else await market_universe()
    if not rows: return {"bottom": [], "growth": []}
    liquid = []
    for x in rows:
        price = _safe_float(x.get("current_price")); volume = _safe_float(x.get("total_volume"))
        if price <= 0 or volume <= 0: continue
        symbol = norm_symbol(x.get("symbol") or "")
        if not symbol or symbol in {"USDT","USDC","DAI","FDUSD","TUSD","USDE","USDS"}: continue
        ath_drop = _safe_float(x.get("drawdown_250d_pct", x.get("ath_change_percentage")))
        ch24 = _safe_float(x.get("price_change_percentage_24h_in_currency"))
        ch7 = _safe_float(x.get("price_change_percentage_7d_in_currency"))
        ch14 = _safe_float(x.get("price_change_percentage_14d_in_currency"))
        ch200 = _safe_float(x.get("price_change_percentage_200d_in_currency"))
        bottom_score = (min(45, max(0, abs(min(0, ath_drop))-30)) + min(18, max(-18, ch7*0.45))
                       + min(12, max(-12, ch14*0.25)) + (5 if ch24 > 0 else -3 if ch24 < -8 else 0)
                       + (4 if ch200 < 0 else 0))
        growth_score = (min(18, max(-18, ch24*0.45)) + min(22, max(-12, ch7*0.45))
                       + min(14, max(-10, ch14*0.25)) - (10 if ch24 > 20 else 0) - (8 if ch7 > 55 else 0))
        xc = dict(x); xc["_bottom_score"] = bottom_score; xc["_growth_score"] = growth_score
        xc["_ath_drop"] = ath_drop; xc["_ch200"] = ch200; liquid.append(xc)
    bottom_pool = [x for x in liquid if x["_ath_drop"] <= -45 and x["_ch200"] < 0]
    bottom_pool.sort(key=lambda x: x["_bottom_score"], reverse=True)
    growth_pool = [x for x in liquid
        if 0 < _safe_float(x.get("price_change_percentage_7d_in_currency")) <= 18
        and _safe_float(x.get("price_change_percentage_24h_in_currency")) <= 6]
    growth_pool.sort(key=lambda x: x["_growth_score"], reverse=True)
    chosen = []; seen = set()
    for lane, pool in (("bottom", bottom_pool[:4]), ("growth", growth_pool[:4])):
        for x in pool:
            key = str(x.get("id") or x.get("symbol") or "")
            if key not in seen: seen.add(key); chosen.append((lane, x))
    async def analyze(lane, x):
        try: return lane, x, await professional_crypto_analysis(norm_symbol(x.get("symbol") or ""))
        except Exception: return lane, x, None
    analyzed = await asyncio.gather(*(analyze(lane, x) for lane, x in chosen))
    out = {"bottom": [], "growth": []}
    for lane, x, ta in analyzed:
        if not ta: continue
        trend = str(ta.get("trend") or "NEUTRAL"); rsi = _safe_float(ta.get("rsi"), 50)
        if str(ta.get("signal_candidate") or "WAIT") != "BUY": continue
        late = (bool(ta.get("late_move_risk")) or _safe_float(ta.get("ema21_distance_atr"), 99) > 1.50 or rsi >= 72)
        if late: continue
        if lane == "bottom":
            if trend not in ("BULLISH","BULLISH_WEAK") or not (30 <= rsi <= 66): continue
        else:
            if trend not in ("BULLISH","BULLISH_WEAK") or not (40 <= rsi <= 68): continue
        out[lane].append({"symbol":norm_symbol(x.get("symbol") or ""),"name":x.get("name") or norm_symbol(x.get("symbol") or ""),
            "price":_safe_float(x.get("current_price")),"ta":ta,"ath_drop":_safe_float(x.get("_ath_drop")),
            "ch24":_safe_float(x.get("price_change_percentage_24h_in_currency")),
            "ch7":_safe_float(x.get("price_change_percentage_7d_in_currency")),
            "score":_safe_float(x.get("_bottom_score" if lane == "bottom" else "_growth_score"))})
    for lane in out:
        out[lane].sort(key=lambda z: (z["score"], _safe_float(z["ta"].get("strength"))), reverse=True)
        out[lane] = out[lane][:3]
    return out

def _cycle_growth_report(data):
    lines = ["🧭 <b>فرصت‌های کف و رشد</b>", "این فهرست نامزد پایش است.", ""]
    for key, title, metric in (("bottom","🪙 <b>اصلاح عمیق</b>","افت از سقف"),
                                ("growth","🚀 <b>مومنتوم رشد</b>","تغییر ۷روزه")):
        lines.append(title); items = data.get(key) or []
        if not items: lines.append("• موردی نیست."); lines.append(""); continue
        for item in items:
            ta = item["ta"]; conf = ta.get("confluence") or {}
            measure = f"افت: {item['ath_drop']:.1f}%" if key == "bottom" else f"۷روزه: {item['ch7']:+.1f}%"
            lines.append(f"• <b>{escape(item['symbol'])}</b> | {measure} | RSI {_safe_float(ta.get('rsi'), 50):.1f} | Confluence {conf.get('score', 50)}/100")
        lines.append("")
    return "\n".join(lines)

async def buy_opportunities_menu(update, context):
    uid = update.effective_user.id
    if not has_analysis_access(uid): await update.message.reply_text("🔒 مشترکین فعال."); return
    msg = await update.message.reply_text("🔎 <b>موتور فرصت خرید</b>\n\nدر حال تحلیل...", parse_mode=ParseMode.HTML)
    try:
        opportunities, btc_status, observation_key = await asyncio.wait_for(_market_alert_scan(), timeout=90)
        cycle_data = await asyncio.wait_for(_cycle_bottom_and_growth_scan(), timeout=90)
        cycle_report = _cycle_growth_report(cycle_data)
        if not opportunities:
            await msg.edit_text("⏳ <b>فرصت تأییدشده‌ای نیست.</b>\n\n" + cycle_report, parse_mode=ParseMode.HTML); return
        await update.message.reply_text(cycle_report, parse_mode=ParseMode.HTML)
        qualified_items = []; pending_items = []
        for item in opportunities:
            if not _alert_candidate_ok(item, btc_status): continue
            m = item["m"]
            confirmed, confirmations, cycle_id = confirm_market_alert(item["symbol"], "BUY", m["price"], observation_key)
            m.update({"confirmed":confirmed,"confirmations":confirmations,"cycle_id":cycle_id,"signal":"BUY" if confirmed else "WAIT"})
            (qualified_items if confirmed else pending_items).append(item)
        qualified_items.sort(key=lambda z: (_safe_float(z["m"].get("score")),
            _safe_float(z["m"].get("strength")), _safe_float(z["m"].get("probability"))), reverse=True)
        if not qualified_items:
            nearest = sorted([z for z in opportunities if z.get("m")],
                            key=lambda z: _safe_float((z.get("m") or {}).get("score")), reverse=True)[:3]
            body = ["🟡 <b>سیگنال تأییدشده نداریم.</b>", f"نامزدهای فیلتر: <b>{len(pending_items)}</b>", ""]
            if nearest:
                body.append("<b>نزدیک‌ترین‌ها (نه توصیه):</b>")
                for item in nearest:
                    m = item.get("m") or {}; ta = m.get("ta") or {}; conf = ta.get("confluence") or {}
                    body.append(f"• <b>{escape(item.get('symbol','?'))}</b> | امتیاز {_safe_float(m.get('score')):.0f}% | Confluence {conf.get('score', 50)}/100")
            await msg.edit_text("\n".join(body), parse_mode=ParseMode.HTML); return
        await msg.delete()
        for i, item in enumerate(qualified_items, 1):
            symbol = item["symbol"]
            text = (f"🎯 <b>فرصت #{i}</b>\n\n" + _buy_opportunity_text(item) + "\n\n⚠️ سود تضمین نیست.")
            markup = InlineKeyboardMarkup([[
                InlineKeyboardButton("📊 تحلیل", callback_data=f"op:analysis:{symbol}"),
                InlineKeyboardButton("📡 سیگنال", callback_data=f"op:signal:{symbol}")]])
            await update.message.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=markup)
    except asyncio.TimeoutError: await msg.edit_text("⏳ اسکن طولانی شد.")
    except Exception: log.exception("buy opp menu")

# ═════════ SMART TRADING ═════════
SMART_SCAN_INTERVAL_SECONDS = max(20, int(os.getenv("SMART_SCAN_INTERVAL_SECONDS", "30")))
SMART_SCAN_CONCURRENCY = max(1, min(6, int(os.getenv("SMART_SCAN_CONCURRENCY", "3"))))
SMART_REENTRY_COOLDOWN_SECONDS = max(300, int(os.getenv("SMART_REENTRY_COOLDOWN_SECONDS", "1800")))
SMART_TRAIL_ACTIVATE_PCT = max(0.30, float(os.getenv("SMART_TRAIL_ACTIVATE_PCT", "0.80")))
SMART_TRAIL_GIVEBACK_PCT = max(0.15, float(os.getenv("SMART_TRAIL_GIVEBACK_PCT", "0.35")))
SMART_MIN_SIGNAL_SCORE = 58
SMART_MIN_PROBABILITY = 48

def smart_trading_status(uid):
    with db() as c:
        pref = c.execute("SELECT smart_enabled FROM alert_preferences WHERE user_id=?", (int(uid),)).fetchone()
        opened = c.execute("""SELECT symbol,entry,stop,target1,target2,opened_at,last_price
            FROM smart_positions WHERE user_id=? AND status='OPEN' ORDER BY opened_at DESC""", (int(uid),)).fetchall()
        recent = c.execute("""SELECT symbol,entry,exit_price,pnl_pct,exit_reason,closed_at
            FROM smart_positions WHERE user_id=? AND status='CLOSED' ORDER BY closed_at DESC LIMIT 5""", (int(uid),)).fetchall()
        count = c.execute("SELECT COUNT(*) FROM watchlist WHERE user_id=? AND asset_type='crypto'", (int(uid),)).fetchone()[0]
    return bool(pref["smart_enabled"]) if pref else True, int(count or 0), opened, recent

async def smart_trading_menu(update, context):
    uid = update.effective_user.id
    if is_blocked(uid) and not is_admin(uid): await update.message.reply_text("🚫 دسترسی محدود."); return
    if not has_paid_subscription(uid):
        await update.message.reply_text("🔒 معاملات هوشمند با اشتراک پولی.", reply_markup=main_kb(uid)); return
    enabled, watch_count, opened, recent = smart_trading_status(uid)
    lines = ["🤖 <b>مرکز معاملات هوشمند</b>", "",
        f"وضعیت: <b>{'🟢 فعال' if enabled else '🔴 متوقف'}</b>",
        f"رمزارزها: <b>{watch_count}</b>", f"فاصله بررسی: <b>{SMART_SCAN_INTERVAL_SECONDS}s</b>", ""]
    if opened:
        lines.append("📂 <b>موقعیت‌های باز</b>")
        for p in opened[:12]:
            last = _safe_float(p["last_price"], _safe_float(p["entry"]))
            change = ((last/float(p["entry"]))-1)*100 if _safe_float(p["entry"]) else 0
            lines.append(f"• <b>{escape(p['symbol'])}</b> | {change:+.2f}% | ورود {_format_price(p['symbol'], p['entry'])} | SL {_format_price(p['symbol'], p['stop'])}")
    else: lines.append("هنوز موقعیت بازی نیست.")
    if recent:
        lines.append("\n🧾 <b>آخرین خروج‌ها</b>")
        for p in recent[:3]:
            pnl = _safe_float(p["pnl_pct"])
            lines.append(f"• {escape(p['symbol'])}: {pnl:+.2f}% — {escape(str(p['exit_reason'] or '?'))}")
    if watch_count == 0: lines.append("\nابتدا از «🪙 افزودن دارایی» رمزارز اضافه کنید.")
    await update.message.reply_text("\n".join(lines), parse_mode=ParseMode.HTML,
        reply_markup=InlineKeyboardMarkup([[
            InlineKeyboardButton("⏸ توقف" if enabled else "▶️ فعال", callback_data="smart:toggle"),
            InlineKeyboardButton("🔄 به‌روزرسانی", callback_data="smart:refresh")]]))

async def smart_trading_callback(update, context):
    q = update.callback_query; await q.answer()
    uid = q.from_user.id
    if is_blocked(uid) and not is_admin(uid): await q.message.reply_text("🚫 دسترسی محدود."); return
    if not has_paid_subscription(uid): await q.message.reply_text("🔒 مشترکین پولی."); return
    if q.data == "smart:toggle":
        with db() as c:
            row = c.execute("SELECT smart_enabled FROM alert_preferences WHERE user_id=?", (uid,)).fetchone()
            new = 0 if row and row["smart_enabled"] else 1
            c.execute("""INSERT INTO alert_preferences(user_id,enabled,interval_seconds,smart_enabled)
                VALUES(?,?,?,?) ON CONFLICT(user_id) DO UPDATE SET smart_enabled=excluded.smart_enabled""",
                (uid, 1, ALERT_INTERVAL_SECONDS, new))
    enabled, watch_count, opened, recent = smart_trading_status(uid)
    lines = ["🤖 <b>مرکز معاملات هوشمند</b>", "",
        f"وضعیت: <b>{'🟢 فعال' if enabled else '🔴 متوقف'}</b>", f"رمزارزها: <b>{watch_count}</b>", ""]
    if opened:
        for p in opened[:12]:
            last = _safe_float(p["last_price"], _safe_float(p["entry"]))
            change = ((last/float(p["entry"]))-1)*100 if _safe_float(p["entry"]) else 0
            lines.append(f"• <b>{escape(p['symbol'])}</b> | {change:+.2f}%")
    else: lines.append("موقعیت بازی نیست.")
    await q.message.edit_text("\n".join(lines), parse_mode=ParseMode.HTML,
        reply_markup=InlineKeyboardMarkup([[
            InlineKeyboardButton("⏸ توقف" if enabled else "▶️ فعال", callback_data="smart:toggle"),
            InlineKeyboardButton("🔄 به‌روزرسانی", callback_data="smart:refresh")]]))

def _smart_signal_ready(a, side):
    if not a or a.get("signal_candidate") != side: return False
    if a.get("signal") != side or not bool(a.get("confirmed")): return False
    if _safe_float(a.get("signal_score")) < SMART_MIN_SIGNAL_SCORE: return False
    if _safe_float(a.get("probability"), 0) < SMART_MIN_PROBABILITY: return False
    return True

async def _smart_scan_symbol(symbol):
    try:
        a = await asyncio.wait_for(analyze(symbol), timeout=55)
        p = await asyncio.wait_for(current_price(symbol), timeout=15)
        price = _safe_float((p or {}).get("price"), _safe_float((a or {}).get("price")))
        if not a or price <= 0: return symbol, None, 0.0
        return symbol, a, price
    except Exception as exc:
        log.warning("smart scan failed %s: %s", symbol, exc); return symbol, None, 0.0

async def _smart_send(app, uid, text):
    try:
        await app.bot.send_message(chat_id=int(uid), text=text, parse_mode=ParseMode.HTML, disable_web_page_preview=True)
        return True
    except Exception: log.exception("smart send failed uid=%s", uid); return False

def _smart_open_position(uid, symbol, entry, stop, target1, target2, score):
    stamp = now_iso()
    with db() as c:
        c.execute("BEGIN IMMEDIATE")
        if c.execute("SELECT id FROM smart_positions WHERE user_id=? AND symbol=? AND status='OPEN' LIMIT 1",
                    (int(uid), symbol)).fetchone(): return None
        last = c.execute("""SELECT closed_at FROM smart_positions WHERE user_id=? AND symbol=? AND status='CLOSED'
            ORDER BY closed_at DESC LIMIT 1""", (int(uid), symbol)).fetchone()
        if last and last["closed_at"]:
            try:
                closed = datetime.fromisoformat(last["closed_at"])
                if (datetime.now(timezone.utc)-closed.astimezone(timezone.utc)).total_seconds() < SMART_REENTRY_COOLDOWN_SECONDS: return None
            except Exception: pass
        cur = c.execute("""INSERT INTO smart_positions(user_id,symbol,status,entry,stop,target1,target2,
            opened_at,last_price,peak_price,signal_score,buy_notified) VALUES(?,?,?,?,?,?,?,?,?,?,?,0)""",
            (int(uid), symbol, "OPEN", float(entry), float(stop), float(target1), float(target2),
             stamp, float(entry), float(entry), float(score)))
        return int(cur.lastrowid)

async def smart_trading_worker(app):
    semaphore = asyncio.Semaphore(SMART_SCAN_CONCURRENCY)
    while True:
        try:
            with db() as c:
                pref_rows = c.execute("SELECT user_id FROM alert_preferences WHERE smart_enabled=1").fetchall()
                watch_rows = c.execute("SELECT user_id,symbol FROM watchlist WHERE asset_type='crypto'").fetchall()
                open_rows = c.execute("SELECT user_id,symbol FROM smart_positions WHERE status='OPEN'").fetchall()
            eligible = set()
            for r in pref_rows:
                uid = int(r["user_id"])
                if is_admin(uid) or has_paid_subscription(uid): eligible.add(uid)
            user_symbols = {uid: set() for uid in eligible}
            for r in watch_rows:
                uid = int(r["user_id"])
                if uid in eligible: user_symbols.setdefault(uid, set()).add(norm_symbol(r["symbol"]))
            for r in open_rows:
                uid = int(r["user_id"])
                if uid in eligible: user_symbols.setdefault(uid, set()).add(norm_symbol(r["symbol"]))
            symbols = sorted({s for vals in user_symbols.values() for s in vals if s})
            if symbols:
                async def bounded_scan(sym):
                    async with semaphore: return await _smart_scan_symbol(sym)
                scan_results = await asyncio.gather(*(bounded_scan(sym) for sym in symbols), return_exceptions=True)
                by_symbol = {}
                for result in scan_results:
                    if isinstance(result, Exception): continue
                    sym, analysis, price = result
                    if analysis and price > 0: by_symbol[sym] = (analysis, price)
                for uid, user_syms in user_symbols.items():
                    for symbol in sorted(user_syms):
                        data = by_symbol.get(symbol)
                        if not data: continue
                        a, price = data
                        with db() as c:
                            pos = c.execute("""SELECT * FROM smart_positions WHERE user_id=? AND symbol=? AND status='OPEN'
                                ORDER BY opened_at DESC LIMIT 1""", (uid, symbol)).fetchone()
                        if pos:
                            entry = _safe_float(pos["entry"]); stop = _safe_float(pos["stop"])
                            target1 = _safe_float(pos["target1"]); peak = max(_safe_float(pos["peak_price"], entry), price)
                            exit_reason = None; exit_price = price
                            if stop > 0 and price <= stop: exit_reason, exit_price = "حد ضرر", stop
                            elif target1 > 0 and price >= target1: exit_reason, exit_price = "هدف اول", target1
                            else:
                                peak_gain = ((peak/entry)-1)*100 if entry > 0 else 0
                                atr_pct = _safe_float(a.get("atr_pct"), 0.0)
                                trail = max(SMART_TRAIL_GIVEBACK_PCT, atr_pct*0.20)
                                if peak_gain >= SMART_TRAIL_ACTIVATE_PCT and price <= peak*(1-trail/100):
                                    exit_reason = f"تریلینگ {trail:.2f}%"
                                elif _smart_signal_ready(a, "SELL"): exit_reason = "سیگنال فروش"
                            if exit_reason:
                                pnl_pct = ((exit_price/entry)-1)*100 if entry > 0 else 0.0
                                with db() as c:
                                    c.execute("""UPDATE smart_positions SET status='CLOSED',last_price=?,peak_price=?,
                                        exit_price=?,exit_reason=?,pnl_pct=?,closed_at=? WHERE id=? AND status='OPEN'""",
                                        (float(price), float(peak), float(exit_price), exit_reason,
                                         float(pnl_pct), now_iso(), pos["id"]))
                                await _smart_send(app, uid,
                                    f"🔴 <b>هشدار خروج</b>\n\n{symbol}\nخروج: {_format_price(symbol, exit_price)}\n"
                                    f"بازده: <b>{pnl_pct:+.2f}%</b>\nعلت: {escape(exit_reason)}\n\n"
                                    "⚠️ خودکار اجرا نمی‌شود.")
                            else:
                                with db() as c:
                                    c.execute("UPDATE smart_positions SET last_price=?,peak_price=? WHERE id=? AND status='OPEN'",
                                              (float(price), float(peak), pos["id"]))
                            continue
                        if not _smart_signal_ready(a, "BUY"): continue
                        entry = price
                        ref = _safe_float(a.get("entry_price"), _safe_float(a.get("price")))
                        exec_m = (a.get("mtf") or {}).get("1H") or a
                        atr_ref = _safe_float(exec_m.get("atr"), 0.0)
                        if ref <= 0 or atr_ref <= 0: continue
                        if abs(entry-ref) > max(0.50*atr_ref, ref*0.008): continue
                        raw_stop = _safe_float(a.get("stop"))
                        if raw_stop <= 0 or raw_stop >= entry: continue
                        risk = entry - raw_stop; risk_pct = risk/entry*100 if entry else 999
                        if risk_pct < 0.20 or risk_pct > 6.0: continue
                        target1 = entry + 1.5*risk; target2 = entry + 2.5*risk
                        pos_id = _smart_open_position(uid, symbol, entry, raw_stop, target1, target2,
                                                      _safe_float(a.get("signal_score")))
                        if not pos_id: continue
                        conf = a.get("confluence") or {}
                        reasons = a.get("reasons_buy") or a.get("reasons") or []
                        reason_text = "\n".join("• "+escape(str(x)) for x in reasons[:5])
                        sent = await _smart_send(app, uid,
                            f"🟢 <b>هشدار ورود</b>\n\n{symbol}\nورود: {_format_price(symbol, entry)}\n"
                            f"SL: {_format_price(symbol, raw_stop)}\nTP1: {_format_price(symbol, target1)}\nTP2: {_format_price(symbol, target2)}\n"
                            f"امتیاز: {_safe_float(a.get('signal_score')):.0f}/100 | Confluence: {conf.get('score', 50)}/100\n\n"
                            f"دلایل:\n{reason_text or 'تأیید MTF'}\n\n⚠️ خودکار اجرا نمی‌شود.")
                        if sent:
                            with db() as c: c.execute("UPDATE smart_positions SET buy_notified=1 WHERE id=?", (pos_id,))
        except Exception: log.exception("smart worker")
        await asyncio.sleep(SMART_SCAN_INTERVAL_SECONDS)

# ═════════ ALERT WORKER ═════════
async def alert_worker(app):
    while True:
        try:
            opportunities, btc_status, observation_key = await asyncio.wait_for(_market_alert_scan(), timeout=90)
            qualified = {}
            for item in opportunities:
                symbol = item["symbol"]
                if _alert_candidate_ok(item, btc_status):
                    qualified[symbol] = item
                    m = item["m"]; ta = m.get("ta") or {}
                    candidate = "BUY" if ta.get("trend") in ("BULLISH","BULLISH_WEAK") else "WAIT"
                    confirmed, confirmations, cycle_id = confirm_market_alert(symbol, candidate, m["price"], observation_key)
                    m.update({"confirmed":confirmed,"confirmations":confirmations,"cycle_id":cycle_id,
                              "signal":candidate if confirmed else "WAIT"})
                else:
                    confirm_market_alert(symbol, "WAIT", _safe_float((item.get("m") or {}).get("price")), observation_key)
            with db() as c:
                active_states = c.execute("SELECT symbol FROM market_alert_state WHERE candidate='BUY' AND confirmations>=?",
                                          (SIGNAL_CONFIRMATIONS_REQUIRED,)).fetchall()
            for row in active_states:
                if row["symbol"] not in qualified: confirm_market_alert(row["symbol"], "WAIT", 0.0, observation_key)
            with db() as c:
                users = c.execute("""SELECT DISTINCT a.user_id FROM alert_preferences a
                    JOIN subscriptions s ON s.user_id=a.user_id
                    WHERE a.enabled=1 AND s.status='active' AND s.end_at>?
                    AND COALESCE(s.source,'')<>'trial' AND COALESCE(s.plan,'')<>?""",
                    (now_iso(), TRIAL_PLAN)).fetchall()
            try:
                v2_update_paper_positions(await market_universe())
                for _sym, _item in qualified.items():
                    _m = _item.get("m") or {}
                    if _m.get("signal") == "BUY" and _m.get("confirmed"):
                        v2_register_signal(_item, _m.get("cycle_id") or observation_key)
            except Exception: log.exception("v2 register")
            for ur in users:
                uid = ur["user_id"]
                utc_day_start = datetime.now(timezone.utc).date().isoformat()
                with db() as c:
                    daily_sent = int(c.execute("SELECT COUNT(*) FROM alert_events WHERE user_id=? AND created_at>=?",
                                              (uid, utc_day_start)).fetchone()[0] or 0)
                if daily_sent >= MAX_DAILY_SIGNALS_PER_USER: continue
                for symbol, item in qualified.items():
                    if daily_sent >= MAX_DAILY_SIGNALS_PER_USER: break
                    m = item["m"]
                    if m.get("signal") != "BUY" or not m.get("confirmed"): continue
                    ta = m.get("ta") or {}
                    a = dict(ta)
                    a.update({"symbol":symbol,"price":m["price"],"strength":_safe_float(m.get("strength")),
                        "probability":_safe_float(m.get("probability")),"opportunity_score":_safe_float(m.get("score")),
                        "signal":"BUY","confirmed":True,"confirmations":int(m.get("confirmations", 0)),
                        "signal_candidate":"BUY","signal_score":_safe_float(ta.get("signal_score"), 0),
                        "reasons_buy":list(m.get("reasons") or [])+list(ta.get("reasons_buy") or []),
                        "reasons_sell":[]})
                    cycle_id = m.get("cycle_id") or observation_key
                    key = f"{symbol}:BUY:cycle:{cycle_id}"
                    with db() as c:
                        c.execute("BEGIN IMMEDIATE")
                        prev = c.execute("""SELECT signal_key FROM alert_events WHERE user_id=? AND symbol=?
                            ORDER BY id DESC LIMIT 1""", (uid, symbol)).fetchone()
                        daily_sent = int(c.execute("SELECT COUNT(*) FROM alert_events WHERE user_id=? AND created_at>=?",
                                                  (uid, utc_day_start)).fetchone()[0] or 0)
                        if (prev and prev["signal_key"] == key) or daily_sent >= MAX_DAILY_SIGNALS_PER_USER: continue
                        cur = c.execute("""INSERT INTO alert_events(user_id,symbol,signal_key,message,created_at)
                            VALUES(?,?,?,?,?)""", (uid, symbol, key, signal_text(a), now_iso()))
                        event_id = cur.lastrowid
                    try:
                        if V2_ENABLED:
                            await app.bot.send_message(uid, v2_signal_markdown(a), parse_mode=ParseMode.MARKDOWN,
                                                      disable_web_page_preview=True)
                        else:
                            await app.bot.send_message(uid, "🔔 <b>فرصت خرید تأییدشده</b>\n\n" + signal_text(a),
                                                      parse_mode=ParseMode.HTML)
                        daily_sent += 1
                    except Exception:
                        log.exception("alert send uid=%s sym=%s", uid, symbol)
                        with db() as c: c.execute("DELETE FROM alert_events WHERE id=?", (event_id,))
                with db() as c:
                    c.execute("UPDATE alert_preferences SET last_check_at=? WHERE user_id=?", (now_iso(), uid))
        except Exception: log.exception("alert worker")
        await asyncio.sleep(ALERT_INTERVAL_SECONDS)

async def backup_worker():
    while True:
        try: await asyncio.to_thread(backup_database, "scheduled")
        except Exception: log.exception("backup")
        await asyncio.sleep(BACKUP_INTERVAL_SECONDS)

async def market_snapshot_worker():
    while True:
        try: await asyncio.gather(current_price("GOLD18"), current_price("XAU"), return_exceptions=True)
        except Exception: log.exception("snapshot")
        await asyncio.sleep(GOLD_HISTORY_INTERVAL_SECONDS)

# ═════════ ADMIN ═════════
async def db_status_command(update, context):
    if not is_admin(update.effective_user.id): return
    d = database_diagnostics()
    with db() as c:
        users = c.execute("SELECT COUNT(*) n FROM users").fetchone()["n"]
        subs = c.execute("SELECT COUNT(*) n FROM subscriptions").fetchone()["n"]
        active = c.execute("SELECT COUNT(*) n FROM subscriptions WHERE status='active' AND end_at>?", (now_iso(),)).fetchone()["n"]
    await update.message.reply_text(
        f"🗄 <b>وضعیت دیتابیس</b>\n\nمسیر: <code>{escape(d['path'])}</code>\n"
        f"فایل: {'✅' if d['exists'] else '❌'} | حجم: {d['size']:,} بایت\n"
        f"Volume /data: {'✅' if d['persistent_path'] else '❌'}\n"
        f"کاربران: {users} | اشتراک: {subs} | فعال: {active}\n"
        f"Backup: {d['backup_count']} | آخرین: {escape(d['latest_backup'])}",
        parse_mode=ParseMode.HTML)

async def backup_command(update, context):
    if not is_admin(update.effective_user.id): return
    path = await asyncio.to_thread(backup_database, "manual")
    if path: await update.message.reply_text(f"✅ Backup:\n<code>{escape(path)}</code>", parse_mode=ParseMode.HTML)
    else: await update.message.reply_text("❌ انجام نشد.")

async def admin_panel(update, context):
    if is_admin(update.effective_user.id):
        await update.message.reply_text("👨‍💼 <b>پنل مدیریت</b>", parse_mode=ParseMode.HTML, reply_markup=admin_kb()); return
    await update.message.reply_text("⛔ دسترسی ندارید.\n\n<code>ADMIN_IDS</code> را تنظیم کنید.", parse_mode=ParseMode.HTML)

async def admin_callback(update, context):
    q = update.callback_query; await q.answer()
    if not is_admin(q.from_user.id): return
    p = q.data.split(":"); action = p[1]
    if action == "stats":
        with db() as c:
            users = c.execute("SELECT COUNT(*) n FROM users").fetchone()["n"]
            active = c.execute("SELECT COUNT(DISTINCT user_id) n FROM subscriptions WHERE status='active' AND end_at>?",
                              (now_iso(),)).fetchone()["n"]
            pending = c.execute("SELECT COUNT(*) n FROM payment_requests WHERE status='pending'").fetchone()["n"]
            assets = c.execute("SELECT COUNT(*) n FROM watchlist").fetchone()["n"]
        await q.message.reply_text(f"📊 کاربران: {users} | فعال: {active} | پرداخت: {pending} | دارایی: {assets}")
    elif action == "broadcast":
        context.user_data["admin_mode"] = "broadcast"
        await q.message.reply_text("📢 متن پیام برای مشترکین فعال را ارسال کنید.")
    elif action == "message":
        context.user_data["admin_mode"] = "message_uid"
        await q.message.reply_text("شناسه عددی کاربر را ارسال کنید.")
    elif action == "block":
        await q.message.reply_text("🛡 <b>مدیریت دسترسی</b>", parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton("🚫 مسدودسازی", callback_data="adm:access:block")],
                [InlineKeyboardButton("✅ رفع مسدودی", callback_data="adm:access:unblock")],
                [InlineKeyboardButton("💳 فعال‌سازی دستی", callback_data="adm:access:sub_on")],
                [InlineKeyboardButton("⛔ غیرفعال‌سازی", callback_data="adm:access:sub_off")]]))
    elif action == "access":
        op = p[2] if len(p) > 2 else ""
        modes = {"block":("block","شناسه مسدودسازی:"),"unblock":("unblock","شناسه رفع:"),
                 "sub_on":("sub_activate_uid","شناسه فعال‌سازی:"),"sub_off":("sub_deactivate","شناسه غیرفعال:")}
        if op in modes:
            context.user_data["admin_mode"] = modes[op][0]
            await q.message.reply_text(modes[op][1])
    elif action == "payments":
        with db() as c:
            rows = c.execute("SELECT * FROM payment_requests WHERE status='pending' ORDER BY id DESC LIMIT 20").fetchall()
        if not rows: await q.message.reply_text("پرداخت در انتظاری نیست."); return
        for r in rows:
            await q.message.reply_text(
                f"💳 #{r['id']}\nکاربر: {r['user_id']}\nپلن: {r['days']} روز\nمبلغ: {r['amount']:,}",
                reply_markup=InlineKeyboardMarkup([[
                    InlineKeyboardButton("✅ تایید", callback_data=f"pay:approve:{r['id']}"),
                    InlineKeyboardButton("❌ رد", callback_data=f"pay:reject:{r['id']}")]]))
    elif action == "users":
        page = int(p[2]) if len(p) > 2 else 0
        with db() as c:
            rows = c.execute("SELECT * FROM users ORDER BY created_at DESC LIMIT 20 OFFSET ?", (page*20,)).fetchall()
        txt = "👥 <b>کاربران</b>\n\n" + "\n".join(f"{r['user_id']} | {escape(r['first_name'] or '-')} | "
                                                  f"{'🚫' if r['blocked'] else '✅'}" for r in rows)
        await q.message.reply_text(txt if rows else "کاربری نیست.", parse_mode=ParseMode.HTML)
    elif action == "db":
        d = database_diagnostics()
        await q.message.reply_text(f"🗄 مسیر: <code>{escape(d['path'])}</code>\n"
            f"حجم: {d['size']:,} | Backup: {d['backup_count']}", parse_mode=ParseMode.HTML)
    elif action == "support":
        with db() as c:
            rows = c.execute("""SELECT * FROM support_messages WHERE direction='user_to_admin'
                ORDER BY id DESC LIMIT 20""").fetchall()
        if not rows: await q.message.reply_text("پیام پشتیبانی نیست."); return
        for r in rows:
            await q.message.reply_text(f"📨 #{r['id']} از {r['user_id']}\n{escape(r['message'] or '[رسانه]')}",
                parse_mode=ParseMode.HTML,
                reply_markup=InlineKeyboardMarkup([[
                    InlineKeyboardButton("↩️ پاسخ", callback_data=f"sup:reply:{r['user_id']}")]]))

# ═════════ CALLBACKS ═════════
async def pick_asset_callback(update, context):
    q = update.callback_query; await q.answer()
    if is_blocked(q.from_user.id) and not is_admin(q.from_user.id):
        await q.message.reply_text("🚫 دسترسی محدود."); return
    try:
        _, cid, sym = q.data.split(":", 2); sym = norm_symbol(sym)
        if not cid or len(cid) > 64: await q.message.reply_text("❌ شناسه نامعتبر."); return
        if not add_watch(q.from_user.id, sym, "crypto", asset_key=cid):
            await q.message.reply_text("⚠️ سقف یا خطا."); return
        await q.message.reply_text(f"✅ <b>{escape(sym)}</b> اضافه شد.", parse_mode=ParseMode.HTML)
    except Exception: log.exception("pick asset")

async def watchlist_delete_callback(update, context):
    q = update.callback_query; await q.answer()
    if is_blocked(q.from_user.id) and not is_admin(q.from_user.id): return
    try:
        _, _, atype, sym = q.data.split(":", 3)
        remove_watch(q.from_user.id, sym, atype)
        await q.message.reply_text(f"✅ {escape(sym)} حذف شد.", parse_mode=ParseMode.HTML)
    except Exception: log.exception("watchlist delete")

async def selected_analysis_callback(update, context):
    q = update.callback_query; await q.answer("در حال ساخت تحلیل...")
    if is_blocked(q.from_user.id) and not is_admin(q.from_user.id): return
    try:
        parts = q.data.split(":", 3); _, atype, sym = parts[:3]; coin_id = parts[3] if len(parts) > 3 else None
        if not has_analysis_access(q.from_user.id): await q.message.reply_text("🔒 مشترکین فعال."); return
        if not user_has_asset(q.from_user.id, sym, atype): await q.message.reply_text("❌ در واچ‌لیست نیست."); return
        coin_id = coin_id or user_asset_key(q.from_user.id, sym, atype)
        a = await asyncio.wait_for(analyze(norm_symbol(sym), coin_id=coin_id), timeout=60)
        await q.message.reply_text(analysis_text(a), parse_mode=ParseMode.HTML)
    except asyncio.TimeoutError: await q.message.reply_text("⏳ طولانی شد.")
    except Exception: log.exception("analysis cb"); await q.message.reply_text("⚠️ انجام نشد.")

async def selected_signal_callback(update, context):
    q = update.callback_query; await q.answer("در حال محاسبه...")
    if is_blocked(q.from_user.id) and not is_admin(q.from_user.id): return
    try:
        parts = q.data.split(":", 3); _, atype, sym = parts[:3]; coin_id = parts[3] if len(parts) > 3 else None
        if not has_paid_subscription(q.from_user.id): await q.message.reply_text("🔒 مشترکین پولی."); return
        if not user_has_asset(q.from_user.id, sym, atype): await q.message.reply_text("❌ در واچ‌لیست نیست."); return
        coin_id = coin_id or user_asset_key(q.from_user.id, sym, atype)
        a = await asyncio.wait_for(analyze(norm_symbol(sym), coin_id=coin_id), timeout=60)
        if not a or a.get("signal_candidate") != "BUY" or a.get("signal") != "BUY" or not a.get("confirmed"):
            await q.message.reply_text("🟡 سیگنال خرید تأییدشده ندارد."); return
        await q.message.reply_text(signal_text(a), parse_mode=ParseMode.HTML)
    except asyncio.TimeoutError: await q.message.reply_text("⏳ طولانی شد.")
    except Exception: log.exception("signal cb")

async def opportunity_action_callback(update, context):
    q = update.callback_query; await q.answer()
    if is_blocked(q.from_user.id) and not is_admin(q.from_user.id): return
    try:
        _, action, sym = q.data.split(":", 2)
        if action not in {"analysis","signal"}: return
        if action == "signal" and not has_paid_subscription(q.from_user.id):
            await q.message.reply_text("🔒 مشترکین پولی."); return
        if action == "analysis" and not has_analysis_access(q.from_user.id):
            await q.message.reply_text("🔒 مشترکین فعال."); return
        a = await asyncio.wait_for(analyze(norm_symbol(sym)), timeout=60)
        if action == "analysis": await q.message.reply_text(analysis_text(a), parse_mode=ParseMode.HTML)
        elif not a or a.get("signal_candidate") != "BUY" or not a.get("confirmed"):
            await q.message.reply_text("🟡 سیگنال تأییدشده ندارد.")
        else: await q.message.reply_text(signal_text(a), parse_mode=ParseMode.HTML)
    except asyncio.TimeoutError: await q.message.reply_text("⏳ طولانی شد.")
    except Exception: log.exception("op cb")

async def payment_admin_callback(update, context):
    q = update.callback_query; await q.answer()
    if not is_admin(q.from_user.id): return
    try:
        _, action, pid_s = q.data.split(":", 2)
        if action not in {"approve","reject"}: return
        pid = int(pid_s)
        with db() as c:
            c.execute("BEGIN IMMEDIATE")
            r = c.execute("SELECT * FROM payment_requests WHERE id=?", (pid,)).fetchone()
            if not r: await q.message.reply_text("❌ پیدا نشد."); return
            if r["status"] != "pending": await q.message.reply_text("ℹ️ قبلاً بررسی شده."); return
            uid = int(r["user_id"])
            if action == "approve":
                days = int(r["days"]); start = datetime.now(timezone.utc)
                existing = c.execute("""SELECT * FROM subscriptions WHERE user_id=? AND status='active' AND end_at>?
                    ORDER BY end_at DESC LIMIT 1""", (uid, now_iso())).fetchone()
                if existing:
                    old_end = datetime.fromisoformat(existing["end_at"]); end = old_end + timedelta(days=days)
                    c.execute("""UPDATE subscriptions SET plan=?,days=?,amount=?,end_at=?,status='active',
                        source='manual',payment_request_id=? WHERE id=?""",
                        (r["plan"], days, r["amount"], end.isoformat(), pid, existing["id"]))
                else:
                    end = start + timedelta(days=days)
                    c.execute("""INSERT INTO subscriptions(user_id,plan,days,amount,start_at,end_at,status,source,
                        payment_request_id,created_at) VALUES(?,?,?,?,?,?,?,?,?,?)""",
                        (uid, r["plan"], days, r["amount"], start.isoformat(), end.isoformat(), "active", "manual", pid, now_iso()))
                c.execute("UPDATE payment_requests SET status='approved',reviewed_at=?,reviewed_by=? WHERE id=? AND status='pending'",
                         (now_iso(), q.from_user.id, pid))
            else:
                c.execute("UPDATE payment_requests SET status='rejected',reviewed_at=?,reviewed_by=? WHERE id=? AND status='pending'",
                         (now_iso(), q.from_user.id, pid))
        if action == "approve":
            await q.message.reply_text("✅ پرداخت تأیید شد.")
            try:
                await context.bot.send_message(uid,
                    f"✅ اشتراک فعال شد.\n📅 مدت: {days} روز\n⏰ پایان: {format_dt(end.isoformat())}",
                    reply_markup=main_kb(uid))
            except Exception: log.exception("notify uid=%s", uid)
        else:
            await q.message.reply_text("❌ رد شد.")
            try: await context.bot.send_message(uid, "❌ رسید رد شد. با پشتیبانی تماس بگیرید.")
            except Exception: pass
    except Exception: log.exception("payment cb")

# ═════════ TEXT ROUTER ═════════
async def text_router(update, context):
    if not update.message or not update.message.text: return
    ensure_user(update.effective_user); uid = update.effective_user.id
    if is_blocked(uid) and not is_admin(uid): return
    text = re.sub(r"\s*🔒\s*$", "", update.message.text.strip()).strip()
    if context.user_data.get("admin_reply_to") is not None and is_admin(uid):
        await send_support_reply(update, context, text); return
    routes = {"🪙 افزودن دارایی":add_asset_prompt,"➕ افزودن دارایی":add_asset_prompt,
              "📋 واچ‌لیست":watchlist_menu,"💰 قیمت لحظه‌ای":live_price_menu,
              "📊 تحلیل تکنیکال":analysis_prompt,"📊 تحلیل":analysis_prompt,
              "📡 سیگنال معاملاتی":signals_menu,"🚨 سیگنال‌ها":signals_menu,
              "🤖 معاملات هوشمند":smart_trading_menu,"🎁 تست رایگان":trial_menu,
              "💳 خرید اشتراک":buy_menu,"👤 وضعیت اشتراک":status_menu,
              "🔔 هشدارهای هوشمند":alerts_menu,"🔔 هشدارها":alerts_menu,
              "📈 عملکرد استراتژی":performance_command,"📡 وضعیت API بازار":live_status_command,
              "📨 پشتیبانی":support_prompt,"📨 ارتباط با پشتیبان":support_prompt,
              "ℹ️ راهنمای ربات":help_text,"ℹ️ راهنما":help_text,"👨‍💼 پنل مدیریت":admin_panel}
    fn = routes.get(text)
    if fn: await fn(update, context); return
    if context.user_data.get("support_mode"):
        delivered = 0
        markup = InlineKeyboardMarkup([[InlineKeyboardButton("↩️ پاسخ", callback_data=f"sup:reply:{uid}")]])
        for aid in ADMIN_IDS:
            try:
                await context.bot.send_message(aid, f"📨 <b>پیام پشتیبانی</b>\n👤 <code>{uid}</code>\n\n{escape(text)}",
                    parse_mode=ParseMode.HTML, reply_markup=markup); delivered += 1
            except Exception: log.exception("support delivery admin=%s", aid)
        if delivered:
            await save_support(uid, text, update.message.message_id)
            context.user_data["support_mode"] = False
            await update.message.reply_text("✅ ارسال شد.")
        else: await update.message.reply_text("❌ ارسال نشد.")
        return
    if context.user_data.get("awaiting_asset"):
        context.user_data.pop("awaiting_asset", None)
        await process_add_asset(update, context, text); return
    if context.user_data.get("admin_mode"):
        mode = context.user_data.pop("admin_mode")
        if mode == "broadcast":
            with db() as c:
                rows = c.execute("""SELECT DISTINCT s.user_id FROM subscriptions s
                    WHERE s.status='active' AND s.end_at>?""", (now_iso(),)).fetchall()
            sent = 0
            for r in rows:
                try:
                    await context.bot.send_message(r["user_id"], f"📢 <b>اطلاعیه</b>\n\n{escape(text)}",
                                                  parse_mode=ParseMode.HTML); sent += 1
                except Exception: pass
            await update.message.reply_text(f"✅ ارسال به {sent} کاربر."); return
        elif mode == "message_uid":
            try:
                parts = text.split(maxsplit=1); uid_target = int(parts[0]); msg = parts[1] if len(parts) > 1 else ""
                await context.bot.send_message(uid_target, f"✉️ <b>پیام مدیر</b>\n\n{escape(msg)}", parse_mode=ParseMode.HTML)
                await update.message.reply_text("✅ ارسال شد.")
            except Exception as e: await update.message.reply_text(f"❌ {escape(str(e))}", parse_mode=ParseMode.HTML)
            return
        elif mode in ("block","unblock"):
            try:
                target = int(text.strip())
                with db() as c:
                    cur = c.execute("UPDATE users SET blocked=? WHERE user_id=?", (1 if mode == "block" else 0, target))
                if cur.rowcount: await update.message.reply_text(f"✅ {'مسدود' if mode == 'block' else 'رفع'} شد.")
                else: await update.message.reply_text("❌ کاربر پیدا نشد.")
            except Exception as e: await update.message.reply_text(f"❌ {escape(str(e))}", parse_mode=ParseMode.HTML)
            return
        elif mode == "sub_activate_uid":
            try:
                target = int(text.strip())
                with db() as c:
                    if not c.execute("SELECT 1 FROM users WHERE user_id=?", (target,)).fetchone():
                        await update.message.reply_text("❌ کاربر پیدا نشد."); return
                context.user_data["sub_target_uid"] = target
                context.user_data["admin_mode"] = "sub_activate_days"
                await update.message.reply_text("مدت (روز) را ارسال کنید:")
            except Exception as e: await update.message.reply_text(f"❌ {escape(str(e))}", parse_mode=ParseMode.HTML)
            return
        elif mode == "sub_activate_days":
            try:
                days = int(text.strip())
                if days < 1 or days > 3650: raise ValueError("بازه: 1-3650")
                target = int(context.user_data.pop("sub_target_uid"))
                now = datetime.now(timezone.utc); old = active_subscription(target); start = now
                if old:
                    try:
                        old_end = datetime.fromisoformat(old["end_at"])
                        if old_end > start: start = old_end
                    except Exception: pass
                end = start + timedelta(days=days)
                with db() as c:
                    c.execute("UPDATE subscriptions SET status='cancelled' WHERE user_id=? AND status='active' AND end_at>?",
                             (target, now_iso()))
                    c.execute("""INSERT INTO subscriptions(user_id,plan,days,amount,start_at,end_at,status,source,
                        payment_request_id,created_at) VALUES(?,?,?,?,?,?,?,?,?,?)""",
                        (target, f"MANUAL{days}", days, 0, now.isoformat(), end.isoformat(),
                         "active", "admin_manual", None, now_iso()))
                await update.message.reply_text(f"✅ اشتراک فعال شد.\n📅 {days} روز\n⏰ پایان: {format_dt(end.isoformat())}")
                try:
                    await context.bot.send_message(target,
                        f"✅ اشتراک فعال شد.\n📅 {days} روز\n⏰ پایان: {format_dt(end.isoformat())}",
                        reply_markup=main_kb(target))
                except Exception: pass
            except Exception as e:
                context.user_data.pop("sub_target_uid", None)
                await update.message.reply_text(f"❌ {escape(str(e))}", parse_mode=ParseMode.HTML)
            return
        elif mode == "sub_deactivate":
            try:
                target = int(text.strip())
                with db() as c:
                    if not c.execute("SELECT 1 FROM users WHERE user_id=?", (target,)).fetchone():
                        await update.message.reply_text("❌ کاربر پیدا نشد."); return
                    cur = c.execute("UPDATE subscriptions SET status='cancelled' WHERE user_id=? AND status='active' AND end_at>?",
                                   (target, now_iso()))
                if cur.rowcount:
                    await update.message.reply_text(f"⛔ غیرفعال شد.")
                    try:
                        await context.bot.send_message(target, "⛔ اشتراک غیرفعال شد.", reply_markup=main_kb(target))
                    except Exception: pass
                else: await update.message.reply_text("ℹ️ اشتراک فعالی نیست.")
            except Exception as e: await update.message.reply_text(f"❌ {escape(str(e))}", parse_mode=ParseMode.HTML)
            return
    if norm_symbol(text) in ("XAU","GOLD18"):
        await process_add_asset(update, context, text); return
    try:
        if await crypto_search(text): await process_add_asset(update, context, text); return
    except Exception: log.exception("symbol lookup")
    await update.message.reply_text("❓ گزینه نامعتبر. از منو استفاده کنید.", reply_markup=main_kb(uid))

async def cancel_command(update, context):
    for k in ("awaiting_asset","support_mode","chat_room","payment_plan","admin_reply_to","admin_mode","message_target","sub_target_uid"):
        context.user_data.pop(k, None)
    await update.message.reply_text("✅ لغو شد.", reply_markup=main_kb(update.effective_user.id))

async def error_handler(update, context):
    log.error("Telegram error", exc_info=context.error)

# ═════════ V2 ═════════
V2_ENABLED = os.getenv("V2_ENABLED", "1").strip().lower() not in {"0","false","no"}
V2_PAPER_ENABLED = os.getenv("V2_PAPER_ENABLED", "1").strip().lower() not in {"0","false","no"}
V2_PAPER_CAPITAL = max(100.0, float(os.getenv("V2_PAPER_CAPITAL", "10000")))
V2_RISK_PER_TRADE_PCT = min(2.0, max(0.1, float(os.getenv("V2_RISK_PER_TRADE_PCT", "1.0"))))
V2_MAX_OPEN_PAPER = max(1, min(3, int(os.getenv("V2_MAX_OPEN_PAPER", "3"))))
V2_LEARNING_HORIZON_HOURS = max(24, int(os.getenv("V2_LEARNING_HORIZON_HOURS", "168")))
V2_MIN_LEARNING_SAMPLES = max(3, int(os.getenv("V2_MIN_LEARNING_SAMPLES", "8")))
V2_TRADINGVIEW_BASE = "https://www.tradingview.com/chart/?symbol=BINANCE%3A"
V2_CRITERIA = ("bull_trend","rsi_zone","macd_positive","adx_strong","volume_confirm","early_entry")

def v2_init_db():
    with db() as c:
        c.executescript("""
        CREATE TABLE IF NOT EXISTS v2_signal_history(id INTEGER PRIMARY KEY AUTOINCREMENT,
            signal_key TEXT NOT NULL UNIQUE,symbol TEXT NOT NULL,created_at TEXT NOT NULL,
            entry REAL NOT NULL,stop REAL NOT NULL,target1 REAL NOT NULL,target2 REAL NOT NULL,
            score REAL NOT NULL DEFAULT 0,feature_json TEXT NOT NULL DEFAULT '{}',
            status TEXT NOT NULL DEFAULT 'OPEN',exit_price REAL,pnl_pct REAL,outcome TEXT,
            resolved_at TEXT,learning_done INTEGER NOT NULL DEFAULT 0);
        CREATE INDEX IF NOT EXISTS idx_v2_signal_status ON v2_signal_history(status,created_at);
        CREATE TABLE IF NOT EXISTS v2_adaptive_weights(criterion TEXT PRIMARY KEY,
            alpha REAL NOT NULL DEFAULT 2,beta REAL NOT NULL DEFAULT 2,updated_at TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS v2_paper_positions(id INTEGER PRIMARY KEY AUTOINCREMENT,
            signal_key TEXT NOT NULL UNIQUE,symbol TEXT NOT NULL,opened_at TEXT NOT NULL,
            entry REAL NOT NULL,stop REAL NOT NULL,target1 REAL NOT NULL,target2 REAL NOT NULL,
            quantity REAL NOT NULL,risk_amount REAL NOT NULL,status TEXT NOT NULL DEFAULT 'OPEN',
            exit_price REAL,pnl_usd REAL,pnl_pct REAL,close_reason TEXT,closed_at TEXT);
        CREATE INDEX IF NOT EXISTS idx_v2_paper_status ON v2_paper_positions(status,opened_at);
        """)
        stamp = now_iso()
        for criterion in V2_CRITERIA:
            c.execute("INSERT OR IGNORE INTO v2_adaptive_weights(criterion,alpha,beta,updated_at) VALUES(?,?,?,?)",
                     (criterion, 2.0, 2.0, stamp))

def v2_feature_snapshot(ta):
    ta = ta or {}; rsi = _safe_float(ta.get("rsi"), 50)
    return {"bull_trend":int(ta.get("trend") in ("BULLISH","BULLISH_WEAK")),
            "rsi_zone":int(45 <= rsi <= 65),"macd_positive":int(_safe_float(ta.get("macd_hist")) > 0),
            "adx_strong":int(_safe_float(ta.get("adx")) >= 20),"volume_confirm":int(bool(ta.get("volume_confirm"))),
            "early_entry":int(bool(ta.get("early_entry")))}

def v2_bayesian_stats():
    if not V2_ENABLED: return {}
    try:
        v2_init_db()
        with db() as c:
            rows = c.execute("SELECT criterion,alpha,beta FROM v2_adaptive_weights").fetchall()
        return {r["criterion"]:{"alpha":float(r["alpha"]),"beta":float(r["beta"]),
                "samples":max(0, int(r["alpha"]+r["beta"]-4)),
                "win_rate":float(r["alpha"])/max(0.0001, float(r["alpha"]+r["beta"]))} for r in rows}
    except Exception: log.exception("v2 stats"); return {}

def v2_apply_adaptive_score(base_score, ta):
    try:
        stats = v2_bayesian_stats(); features = v2_feature_snapshot(ta)
        deltas, weights = [], []
        for name, active in features.items():
            if not active: continue
            item = stats.get(name) or {}
            if int(item.get("samples", 0)) < V2_MIN_LEARNING_SAMPLES: continue
            rate = float(item.get("win_rate", 0.5))
            confidence = min(1.0, int(item.get("samples", 0))/30.0)
            weight = confidence*(0.5+abs(rate-0.5))
            deltas.append((rate-0.5)*8.0*confidence); weights.append(weight)
        if not deltas or sum(weights) <= 0: return float(base_score)
        adjustment = sum(d*w for d, w in zip(deltas, weights))/sum(weights)
        return _clamp(float(base_score) + _clamp(adjustment, -4.0, 4.0))
    except Exception: return float(base_score)

def v2_register_signal(item, cycle_id=None):
    if not V2_ENABLED: return False
    m = (item or {}).get("m") or {}; ta = m.get("ta") or {}
    symbol = norm_symbol(item.get("symbol") or ta.get("symbol") or "")
    entry = _safe_float(m.get("price") or ta.get("price")); stop = _safe_float(ta.get("stop"))
    targets = ta.get("targets") or []
    t1 = _safe_float(targets[0]) if len(targets) > 0 else 0
    t2 = _safe_float(targets[1]) if len(targets) > 1 else 0
    if not symbol or entry <= 0 or stop <= 0 or t1 <= entry or t2 <= entry: return False
    risk_per_unit = entry - stop
    if risk_per_unit <= 0: return False
    if (t1-entry)/risk_per_unit < 1.0: return False
    key = f"{symbol}:{cycle_id or int(time.time()//600)}"
    features = v2_feature_snapshot(ta); stamp = now_iso()
    try:
        v2_init_db()
        with db() as c:
            c.execute("BEGIN IMMEDIATE")
            cur = c.execute("""INSERT OR IGNORE INTO v2_signal_history(signal_key,symbol,created_at,entry,stop,target1,target2,score,feature_json)
                VALUES(?,?,?,?,?,?,?,?,?)""", (key, symbol, stamp, entry, stop, t1, t2,
                _safe_float(m.get("score")), json.dumps(features, ensure_ascii=False)))
            inserted = cur.rowcount > 0
            if inserted and V2_PAPER_ENABLED:
                open_count = int(c.execute("SELECT COUNT(*) FROM v2_paper_positions WHERE status='OPEN'").fetchone()[0] or 0)
                already = c.execute("SELECT 1 FROM v2_paper_positions WHERE symbol=? AND status='OPEN' LIMIT 1", (symbol,)).fetchone()
                if open_count < V2_MAX_OPEN_PAPER and not already:
                    risk_amount = V2_PAPER_CAPITAL*V2_RISK_PER_TRADE_PCT/100.0
                    quantity = risk_amount/risk_per_unit
                    c.execute("""INSERT OR IGNORE INTO v2_paper_positions(signal_key,symbol,opened_at,entry,stop,target1,target2,
                        quantity,risk_amount) VALUES(?,?,?,?,?,?,?,?,?)""",
                        (key, symbol, stamp, entry, stop, t1, t2, quantity, risk_amount))
        return inserted
    except Exception: log.exception("v2 register"); return False

def v2_resolve_learning(signal_key, exit_price, outcome, pnl_pct):
    try:
        with db() as c:
            row = c.execute("SELECT feature_json,learning_done FROM v2_signal_history WHERE signal_key=?", (signal_key,)).fetchone()
            if not row or row["learning_done"]: return
            features = json.loads(row["feature_json"] or "{}"); won = outcome == "WIN"; stamp = now_iso()
            for criterion in V2_CRITERIA:
                if int(features.get(criterion, 0)):
                    c.execute("UPDATE v2_adaptive_weights SET alpha=alpha+?,beta=beta+?,updated_at=? WHERE criterion=?",
                             (1.0 if won else 0.0, 0.0 if won else 1.0, stamp, criterion))
            c.execute("""UPDATE v2_signal_history SET status='CLOSED',exit_price=?,pnl_pct=?,outcome=?,
                resolved_at=?,learning_done=1 WHERE signal_key=?""",
                (exit_price, pnl_pct, outcome, stamp, signal_key))
    except Exception: log.exception("v2 learning")

def v2_update_paper_positions(market_rows):
    if not V2_ENABLED or not V2_PAPER_ENABLED: return
    prices = {}
    for row in market_rows or []:
        sym = norm_symbol(row.get("symbol") or ""); px = _safe_float(row.get("current_price"))
        if sym and px > 0: prices[sym] = px
    if not prices: return
    try:
        v2_init_db()
        with db() as c:
            positions = c.execute("SELECT * FROM v2_paper_positions WHERE status='OPEN'").fetchall()
        for pos in positions:
            price = prices.get(pos["symbol"])
            if not price: continue
            entry, stop, t1 = float(pos["entry"]), float(pos["stop"]), float(pos["target1"])
            age_hours = (datetime.now(timezone.utc)-datetime.fromisoformat(pos["opened_at"]).astimezone(timezone.utc)).total_seconds()/3600
            reason = None; exit_price = price
            if price <= stop: reason, exit_price = "STOP_LOSS", stop
            elif price >= t1: reason, exit_price = "TAKE_PROFIT_1", t1
            elif age_hours >= V2_LEARNING_HORIZON_HOURS: reason = "TIME_EXIT"
            if not reason: continue
            fee_pct = max(0.0, float(os.getenv("V2_PAPER_FEE_PCT", "0.20")))
            gross_pct = (exit_price/entry-1.0)*100; net_pct = gross_pct-fee_pct
            qty = float(pos["quantity"]); pnl_usd = (exit_price-entry)*qty-(entry*qty*fee_pct/100.0)
            outcome = "WIN" if net_pct > 0 else "LOSS"
            with db() as c:
                c.execute("""UPDATE v2_paper_positions SET status='CLOSED',exit_price=?,pnl_usd=?,pnl_pct=?,
                    close_reason=?,closed_at=? WHERE id=? AND status='OPEN'""",
                    (exit_price, pnl_usd, net_pct, reason, now_iso(), pos["id"]))
            v2_resolve_learning(pos["signal_key"], exit_price, outcome, net_pct)
    except Exception: log.exception("v2 paper update")

def v2_paper_summary():
    v2_init_db()
    with db() as c:
        total = int(c.execute("SELECT COUNT(*) FROM v2_paper_positions WHERE status='CLOSED'").fetchone()[0] or 0)
        wins = int(c.execute("SELECT COUNT(*) FROM v2_paper_positions WHERE status='CLOSED' AND pnl_usd>0").fetchone()[0] or 0)
        opened = int(c.execute("SELECT COUNT(*) FROM v2_paper_positions WHERE status='OPEN'").fetchone()[0] or 0)
        pnl = float(c.execute("SELECT COALESCE(SUM(pnl_usd),0) FROM v2_paper_positions WHERE status='CLOSED'").fetchone()[0] or 0)
        rows = c.execute("""SELECT symbol,entry,stop,target1,opened_at FROM v2_paper_positions
            WHERE status='OPEN' ORDER BY opened_at DESC LIMIT 10""").fetchall()
    return {"closed":total,"wins":wins,"win_rate":(wins/total*100 if total else 0),
            "open":opened,"pnl":pnl,"positions":rows}

def v2_performance_text():
    summary = v2_paper_summary(); stats = v2_bayesian_stats()
    lines = ["📒 *گزارش Paper Trading v2*",
             f"معاملات بسته: *{summary['closed']}*",
             f"نرخ برد: *{summary['win_rate']:.1f}%*",
             f"معاملات باز: *{summary['open']}*",
             f"PnL فرضی: *{summary['pnl']:+.2f} USDT*", "",
             "*عملکرد معیارها (Bayesian)*"]
    for name, item in stats.items():
        label = {"bull_trend":"روند","rsi_zone":"RSI","macd_positive":"MACD",
                 "adx_strong":"ADX","volume_confirm":"حجم","early_entry":"ورود زودهنگام"}.get(name, name)
        lines.append(f"• {label}: {item['win_rate']*100:.1f}% | نمونه: {item['samples']}")
    lines.append("\n⚠️ تا جمع‌شدن نمونه کافی، نرخ‌ها تخمینی هستند.")
    return "\n".join(lines)

async def performance_command(update, context):
    if not is_admin(update.effective_user.id) and not has_paid_subscription(update.effective_user.id):
        await update.message.reply_text("🔒 مشترکین فعال."); return
    try: await update.message.reply_text(v2_performance_text(), parse_mode=ParseMode.MARKDOWN)
    except Exception: await update.message.reply_text("گزارش در دسترس نیست.")

def v2_signal_markdown(a):
    symbol = norm_symbol(a.get("symbol") or "")
    entry = _safe_float(a.get("price")); stop = _safe_float(a.get("stop"))
    targets = a.get("targets") or []
    t1 = _safe_float(targets[0]) if len(targets) > 0 else 0
    t2 = _safe_float(targets[1]) if len(targets) > 1 else 0
    risk = entry-stop if entry > stop > 0 else 0
    rr = (t1-entry)/risk if risk > 0 and t1 > entry else 0
    tv = V2_TRADINGVIEW_BASE + symbol + "USDT"
    return ("🚨 *سیگنال خرید MARKET AI v2*\n\n"
        f"*دارایی:* `{symbol}/USDT`\n"
        f"*امتیاز فرصت:* `{_safe_float(a.get('opportunity_score')):.1f}/100`\n"
        f"*ورود:* `{_format_price(symbol, entry)}`\n"
        f"*SL:* `{_format_price(symbol, stop)}`\n"
        f"*TP1:* `{_format_price(symbol, t1)}`\n"
        f"*TP2:* `{_format_price(symbol, t2)}`\n"
        f"*RR:* `{rr:.2f}`\n\n"
        f"[نمودار TradingView]({tv})\n\n_معامله خودکار نیست._")

# ═════════ STATUS / STARTUP ═════════
async def live_status_command(update, context):
    data = await http_json(f"{NOBITEX_BASE_URL}/market/stats", {"srcCurrency":"btc","dstCurrency":"usdt"}, ttl=5, retries=1)
    stats = (data or {}).get("stats") or {}; btc = stats.get("btc-usdt")
    if btc:
        price = _safe_float(btc.get("latest") or btc.get("dayClose"))
        status = "🟢 API نوبیتکس در دسترس است"
        detail = f"\nقیمت BTC: <b>{price:,.2f} USDT</b>\nتغییر: <b>{_safe_float(btc.get('dayChange')):+.2f}%</b>"
    else:
        status = "🔴 دریافت اطلاعات ناموفق"; detail = "\nاتصال را بررسی کنید."
    await update.effective_message.reply_text(
        "📡 <b>وضعیت منبع داده</b>\n\n"
        f"منبع: <b>Nobitex Public API</b>\n{status}{detail}\n"
        "قیمت، کندل‌ها و اندیکاتورها بر اساس بازارهای USDT نوبیتکس.",
        parse_mode=ParseMode.HTML)

async def post_init(app):
    init_db(); v2_init_db()
    try: await app.bot.delete_webhook(drop_pending_updates=False)
    except Exception as e: log.warning("delete webhook: %s", e)
    app.create_task(alert_worker(app))
    app.create_task(smart_trading_worker(app))
    app.create_task(backup_worker())
    app.create_task(market_snapshot_worker())
    log.info("MARKET AI v21.1 BALANCED started | signal_score=%s opportunity=%s rr=%s confirm=%s | cache=%s",
             SIGNAL_MIN_SCORE, ALERT_OPPORTUNITY_MIN, MIN_RR_RATIO, SIGNAL_CONFIRMATIONS_REQUIRED, len(CACHE))

async def post_shutdown(app):
    global HTTP_SESSION
    if HTTP_SESSION and not HTTP_SESSION.closed: await HTTP_SESSION.close()

def main():
    if not BOT_TOKEN: raise RuntimeError("TELEGRAM_BOT_TOKEN is not set")
    init_db(); v2_init_db()
    app = Application.builder().token(BOT_TOKEN).post_init(post_init).post_shutdown(post_shutdown).build()
    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("help", help_text))
    app.add_handler(CommandHandler("cancel", cancel_command))
    app.add_handler(CommandHandler("backup", backup_command))
    app.add_handler(CommandHandler("dbstatus", db_status_command))
    app.add_handler(CommandHandler("admin", admin_panel))
    app.add_handler(CommandHandler("performance", performance_command))
    app.add_handler(CommandHandler("live", live_status_command))
    app.add_handler(CommandHandler("paper", performance_command))
    app.add_handler(CallbackQueryHandler(admin_callback, pattern=r"^adm:"))
    app.add_handler(CallbackQueryHandler(payment_admin_callback, pattern=r"^pay:(approve|reject):"))
    app.add_handler(CallbackQueryHandler(plan_callback, pattern=r"^plan:"))
    app.add_handler(CallbackQueryHandler(trial_callback, pattern=r"^trial:start$"))
    app.add_handler(CallbackQueryHandler(trial_check_callback, pattern=r"^trial:check$"))
    app.add_handler(CallbackQueryHandler(alert_callback, pattern=r"^alert:toggle$"))
    app.add_handler(CallbackQueryHandler(smart_trading_callback, pattern=r"^smart:(toggle|refresh)$"))
    app.add_handler(CallbackQueryHandler(pick_asset_callback, pattern=r"^pick:"))
    app.add_handler(CallbackQueryHandler(watchlist_delete_callback, pattern=r"^wl:del:"))
    app.add_handler(CallbackQueryHandler(selected_price_callback, pattern=r"^price:"))
    app.add_handler(CallbackQueryHandler(selected_analysis_callback, pattern=r"^analysis:"))
    app.add_handler(CallbackQueryHandler(selected_signal_callback, pattern=r"^signal:"))
    app.add_handler(CallbackQueryHandler(opportunity_action_callback, pattern=r"^op:"))
    app.add_handler(CallbackQueryHandler(support_reply_callback, pattern=r"^sup:reply:"))
    app.add_handler(MessageHandler(
        (filters.PHOTO | filters.Document.ALL | filters.VOICE) & ~filters.COMMAND, support_media), group=-1)
    app.add_handler(MessageHandler(filters.PHOTO, receipt_photo))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, text_router))
    app.add_error_handler(error_handler)
    log.info("MARKET AI v21.1 PRO polling started")
    app.run_polling(allowed_updates=Update.ALL_TYPES, drop_pending_updates=False)

if __name__ == "__main__":
    main()
