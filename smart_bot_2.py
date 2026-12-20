"""
FVG + OB BOT - MEXC / BingX / Bitunix (USDT perpetuals). Сигналы и сопровождение, ордера НЕ открывает.

Логика
  1. Зоны на 4H: FVG и OB. Тренд по структуре 4H (HH/HL или LH/LL):
       LONG - только при восходящем тренде, SHORT - только при нисходящем.
       FVG - разрыв из 3 свечей, среди них импульсная средняя свеча.
       OB  - последняя противоположная свеча перед импульсом, который пробил структуру (BOS).
  2. Лимитный вход на краю зоны, БЕЗ ожидания подтверждения:
       сигнал выдаётся, только если цена ещё НЕ коснулась зоны (1H и 15m свечи после формирования).
       LONG: лимитка на верхе зоны; SHORT: на низу зоны. Касание до выдачи = сетап отпадает.
       Лимит исполняется, когда цена дошла до него; не исполнился за ENTRY_TTL_HOURS - снимается.
  3. Стоп от входа: LONG - ниже входа, SHORT - выше, на SL_ATR_MULT * ATR(1H).
     Цели - края противоположных зон 4H: TP1 - ближний край ближайшей зоны,
     TP2 - дальний край следующей. Обе не ниже RR (TP1_MIN_RR / MIN_RR). Нет зоны - сигнала нет.
  4. Сопровождение (по 1m-свечам, как в hunter_scalper):
       TP1 -> закрывается TP1_SHARE позиции, стоп переносится в безубыток.
       TP2 -> закрывается остаток. Стоп в безубытке -> выход в 0 по остатку.
       Стоп до TP1 -> -1R. Истёк TRADE_TTL_HOURS -> выход по последней цене.
     Комиссии вычитаются из R.

Установка:  pip install ccxt pandas numpy requests pyyaml
Запуск:     python smart_bot_2.py            # бот
            python smart_bot_2.py stats      # статистика по журналу
Настройки:  smart_bot_2_config.yml рядом с ботом (переменные окружения главнее).
"""

import os
import sys
import csv
import json
import time
import logging
import hashlib
import atexit
from collections import Counter
from datetime import datetime
from zoneinfo import ZoneInfo
from pathlib import Path

import requests
import ccxt
import numpy as np
import pandas as pd

# ----------------------------- CONFIG -----------------------------

CONFIG_FILE = Path(os.environ.get("CONFIG_FILE", "smart_bot_2_config.yml"))


def _parse_flat_yaml(text):
    data = {}
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or ":" not in line:
            continue
        key, _, value = line.partition(":")
        value = value.strip()
        if value[:1] in ("'", '"'):
            q = value[0]
            end = value.find(q, 1)
            value = value[1:end] if end > 0 else value[1:]
        else:
            value = value.split(" #", 1)[0].strip()
        data[key.strip()] = value
    return data


def _load_yaml(path):
    if not path.exists():
        return {}
    try:
        text = path.read_text(encoding="utf-8")
        try:
            import yaml
            data = yaml.safe_load(text) or {}
        except ImportError:
            data = _parse_flat_yaml(text)
        return {str(k).strip().upper(): v for k, v in data.items() if v is not None}
    except Exception as exc:
        print(f"WARNING: cannot read config {path}: {exc}", file=sys.stderr)
        return {}


YAML_CFG = _load_yaml(CONFIG_FILE)


def cfg(name, default=""):
    if name in os.environ:
        return os.environ[name]
    value = YAML_CFG.get(name)
    if value is None:
        return default
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (list, tuple)):
        return ",".join(str(v) for v in value)
    return str(value)


TZ = ZoneInfo(cfg("TIMEZONE", "Europe/Istanbul"))
STATE_FILE = Path(cfg("STATE_FILE", "fvg_ob_state.json"))
JOURNAL_FILE = Path(cfg("JOURNAL_FILE", "fvg_ob_journal.csv"))
LOG_FILE = cfg("LOG_FILE", "fvg_ob_bot.log")
TG_TOKEN = cfg("TELEGRAM_TOKEN", "")
TG_CHAT = cfg("TELEGRAM_CHAT_ID", "")

EXCHANGE_NAMES = [x.strip().lower() for x in cfg("EXCHANGES", "mexc,bingx,bitunix").split(",") if x.strip()]
MAX_SYMBOLS = int(cfg("MAX_SYMBOLS", "25"))
BOT_NAME = str(cfg("BOT_NAME", "Smart bot 2.0"))
REPORT_HOUR = int(cfg("REPORT_HOUR", "21"))                 # итог запуска раз в сутки в этот час (по TIMEZONE)
RESET_TOKEN = str(cfg("RESET_TOKEN", "") or "").strip()        # поменяйте значение, чтобы сбросить поиск один раз
COIN_COOLDOWN_HOURS = float(cfg("COIN_COOLDOWN_HOURS", "24"))   # монета не повторяется столько часов (на всех биржах)

# Только крипта: топ-100 по капитализации, без акций, сырья, золота и фиата. Список можно править.
CRYPTO_TOP = set("""
BTC ETH XRP BNB SOL TRX DOGE ADA BCH HYPE LINK XLM ZEC SUI AVAX LTC SHIB HBAR TON CRO DOT UNI XMR
MNT PEPE AAVE BGB NEAR APT ICP ETC ONDO TAO KAS POL RENDER ATOM ARB FIL OP IMX VET INJ TIA SEI STX
GRT ALGO BONK WIF FLOKI JUP PYTH ENA WLD FET RUNE SAND MANA AXS GALA CRV LDO MKR SNX COMP DYDX GMX
PENDLE JASMY KAVA ROSE CFX NEO XTZ EOS FLOW THETA CHZ ENJ ZIL IOTA KSM WAVES DASH ZEN AR CELO ANKR
BTT LUNC BAT MASK FTM S
""".split())
CRYPTO_TOP_ONLY = cfg("CRYPTO_TOP_ONLY", "false").lower() in ("1", "true", "yes")   # true = только топ-100
# Акции, сырьё, металлы, нефть, индексы и ETF - не криптовалюта. Названия можно дополнить в конфиге EXCLUDE_SYMBOLS.
NON_CRYPTO = {x.strip().upper() for x in cfg(
    "EXCLUDE_SYMBOLS",
    "KORU,SMSN,INTC,INTCSTOCK,XPD,XPT,USOIL,UKOIL,BZ,CL,EWY,AMZN,META,NVDA,TSLA,AAPL,MSFT,GOOGL,GOOG,AMD,"
    "PLTR,COIN,HOOD,MSTR,MU,MUSTOCK,SNDK,SNDKSTOCK,SOXL,SOXS,XAU,XAUT,XAG,SILVER,GOLD,PLATINUM,PALLADIUM,"
    "COPPER,NATGAS,NG,WTI,BRENT,BRENTOIL,OIL,QQQ,SPY,TLT,EUR,JPY,SP500,US500,NDX,USTECH,DJI,KIOXIA,SKHYNIX",
).split(",") if x.strip()}
MIN_VOLUME = float(cfg("MIN_VOLUME", "3000000"))
MAX_SPREAD_PCT = float(cfg("MAX_SPREAD_PCT", "0.15"))
SCAN_SECONDS = max(15, int(cfg("SCAN_SECONDS", "60")))
RUN_ONCE = cfg("RUN_ONCE", "false").lower() in ("1", "true", "yes")

ZONE_LOOKBACK = {"4h": int(cfg("LOOKBACK_4H", "30")), "1h": int(cfg("LOOKBACK_1H", "60"))}
IMPULSE_LEG_BARS = int(cfg("IMPULSE_LEG_BARS", "40"))   # импульс ищем от минимума/максимума за столько свечей до зоны
IMPULSE_ATR = float(cfg("IMPULSE_ATR", "1.2"))         # импульс: диапазон свечи >= N * ATR
ENTRY_TTL_HOURS = float(cfg("ENTRY_TTL_HOURS", "48"))
EXCHANGE_MAX_FAILS = int(cfg("EXCHANGE_MAX_FAILS", "3"))     # сколько запусков подряд биржа не подключается, прежде чем отключить
REENABLE_EXCHANGES = [x.strip().lower() for x in cfg("REENABLE_EXCHANGES", "").split(",") if x.strip()]        # лимит снимается, если не исполнен столько часов
SL_ATR_MULT = float(cfg("SL_ATR_MULT", "1.5"))         # стоп от входа, в ATR (1H)
MAX_STOP_PCT = float(cfg("MAX_STOP_PCT", "4.0"))
MIN_RR = float(cfg("MIN_RR", "1.0"))                   # минимальный RR для TP2
TP1_MIN_RR = float(cfg("TP1_MIN_RR", "1.0"))           # минимальный RR для TP1
TP1_SHARE = float(cfg("TP1_SHARE", "0.5"))             # доля позиции, закрываемая на TP1
TRADE_TTL_HOURS = float(cfg("TRADE_TTL_HOURS", "24"))
MAX_OPEN_SIGNALS = int(cfg("MAX_OPEN_SIGNALS", "5"))
COOLDOWN_MINUTES = int(cfg("COOLDOWN_MINUTES", "60"))
FEE_PCT = float(cfg("FEE_PCT", "0.05"))                # комиссия одной стороны, %

TF_MS = {"15m": 900_000, "1m": 60_000, "1h": 3_600_000, "4h": 14_400_000}
FRAME_LIMIT = 200
CANDLE_DELAY_MS = 2_000
SYMBOLS_TTL = 300

logging.basicConfig(
    level=cfg("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[logging.StreamHandler(), logging.FileHandler(LOG_FILE, encoding="utf-8")],
)
log = logging.getLogger("FVG_OB")

FRAME_CACHE = {}    # (exchange, symbol, tf) -> (expire_ms, df)
SYMBOL_CACHE = {}   # exchange -> (expire_ts, symbols)
SCANNED = {}        # (exchange, symbol) -> open time последней закрытой 15m-свечи, уже проверенной
RUN = {"start": 0, "checked": set(), "zones": 0, "new": 0}   # статистика текущего запуска
STATE_REF = {"state": None}


# ----------------------------- UTILS / STATE -----------------------------

def now_ms():
    return int(time.time() * 1000)


def now_dt():
    return datetime.now(TZ)


def hhmm(ms):
    return datetime.fromtimestamp(ms / 1000, TZ).strftime("%d.%m %H:%M")


def default_state():
    return {"signals": {}, "used_zones": {}, "last_signal": {}, "started_ms": 0}


def load_state():
    try:
        data = json.loads(STATE_FILE.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            raise ValueError("bad state")
        for k, v in default_state().items():
            data.setdefault(k, v)
        return data
    except (OSError, ValueError, TypeError):
        return default_state()


def save_state(state):
    STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
    tmp = STATE_FILE.with_suffix(STATE_FILE.suffix + ".tmp")
    tmp.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, STATE_FILE)


def telegram(text, reply_to=None):
    """Отправляет сообщение. Возвращает message_id отправленного (или False при ошибке).
    reply_to - message_id сообщения, на которое отвечаем (сообщение станет ссылкой на сигнал)."""
    if not TG_TOKEN or not TG_CHAT:
        log.info("Telegram not configured; message:\n%s", text)
        return False
    payload = {"chat_id": TG_CHAT, "text": text[:4000], "disable_web_page_preview": True}
    if reply_to:
        payload["reply_parameters"] = {"message_id": int(reply_to), "allow_sending_without_reply": True}
    try:
        r = requests.post(
            f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage",
            json=payload,
            timeout=15,
        )
        if r.status_code != 200:
            # Telegram объясняет причину в теле ответа (chat not found, can't parse, и т.п.)
            log.error("Telegram HTTP %s: %s", r.status_code, r.text[:300])
            return False
        data = r.json()
        if not data.get("ok"):
            return False
        return data["result"]["message_id"]
    except Exception:
        log.exception("Telegram send failed")
        return False


# ----------------------------- EXCHANGES -----------------------------

def make_exchange(name):
    cls = getattr(ccxt, name, None)
    if cls is None:
        raise ValueError(f"в ccxt нет биржи '{name}' (нужен отдельный адаптер)")
    return cls({"enableRateLimit": True, "timeout": 25000, "options": {"defaultType": "swap"}})


def load_exchanges(state):
    """Подключает биржи. Нет в ccxt - отключается сразу. Временный сбой - отключается после EXCHANGE_MAX_FAILS запусков подряд."""
    fails = state.setdefault("ex_fail", {})
    off = state.setdefault("ex_off", {})
    for name in REENABLE_EXCHANGES:
        if off.pop(name, None):
            log.info("Возвращаю биржу в работу: %s", name)
            fails.pop(name, None)
    result = {}
    for name in EXCHANGE_NAMES:
        if name in off:
            log.warning("Пропускаю %s: отключена (%s). Вернуть: REENABLE_EXCHANGES=%s", name, off[name], name)
            continue
        if getattr(ccxt, name, None) is None:
            off[name] = "нет в ccxt"
            log.error("Отключаю %s: в ccxt нет такой биржи", name)
            telegram(f"⚠️ Биржа {name} отключена: в ccxt нет такой биржи. Бот работает с остальными.")
            continue
        try:
            ex = make_exchange(name)
            ex.load_markets()
            result[name] = ex
            fails[name] = 0
            log.info("Подключено: %s", name)
        except Exception as exc:
            fails[name] = int(fails.get(name, 0)) + 1
            log.error("Не подключилась %s (%s из %s): %s", name, fails[name], EXCHANGE_MAX_FAILS, exc)
            if fails[name] >= EXCHANGE_MAX_FAILS:
                off[name] = f"не подключалась {fails[name]} запуска подряд"
                telegram(f"⚠️ Биржа {name} отключена: не подключалась {fails[name]} запуска подряд. "
                         f"Ошибка: {str(exc)[:200]}")
    save_state(state)
    return result


def is_usdt_swap(m):
    # линейные перпетуалы, расчёт в USDT или USDC (Hyperliquid считается в USDC)
    quote = m.get("quote")
    return (m.get("active") is not False and m.get("swap") and m.get("linear")
            and quote in ("USDT", "USDC") and m.get("settle") == quote)


def is_crypto_base(base):
    """Криптовалюта, а не акция/сырьё/индекс: HIP-3 рынки с дефисом (XYZ-KORU), токенизированные акции (*STOCK),
    рынки с суффиксом 2USD (NCCO..., NCSK...) и названия из NON_CRYPTO."""
    b = base.upper()
    if not b or "-" in b or b.endswith("STOCK") or b.endswith("2USD"):
        return False
    return b not in NON_CRYPTO


def get_symbols(ex):
    tickers = ex.fetch_tickers()
    out = []
    for sym, m in ex.markets.items():
        if not is_usdt_swap(m):
            continue
        base = str(m.get("base") or "").upper()
        if CRYPTO_TOP_ONLY and base not in CRYPTO_TOP:
            continue
        if not is_crypto_base(base):
            continue
        t = tickers.get(sym) or {}
        try:
            qv = float(t.get("quoteVolume") or 0)
            if not qv and t.get("baseVolume") and t.get("last"):
                qv = float(t["baseVolume"]) * float(t["last"])
            bid, ask = float(t.get("bid") or 0), float(t.get("ask") or 0)
            spread = ((ask - bid) / ((ask + bid) / 2) * 100) if bid > 0 and ask > 0 else 999
        except (TypeError, ValueError):
            continue
        if qv >= MIN_VOLUME and spread <= MAX_SPREAD_PCT:
            out.append((sym, qv))
    out.sort(key=lambda x: -x[1])
    return [s for s, _ in out[:MAX_SYMBOLS]]


def symbols_cached(ex):
    hit = SYMBOL_CACHE.get(ex.id)
    if hit and time.time() < hit[0]:
        return hit[1]
    syms = get_symbols(ex)
    SYMBOL_CACHE[ex.id] = (time.time() + SYMBOLS_TTL, syms)
    return syms


# ----------------------------- DATA -----------------------------

def prepare(rows, tf, now):
    """Только закрытые свечи. ATR(14) для импульса и буферов."""
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows, columns=["ts", "open", "high", "low", "close", "volume"])
    for col in df.columns:
        df[col] = pd.to_numeric(df[col], errors="coerce")
    df = df.dropna()
    df = df[df.ts + TF_MS[tf] <= now]
    df = df.drop_duplicates("ts").sort_values("ts").reset_index(drop=True)
    if len(df) < 30:
        return pd.DataFrame()
    prev = df.close.shift(1)
    tr = pd.concat([df.high - df.low, (df.high - prev).abs(), (df.low - prev).abs()], axis=1).max(axis=1)
    df["atr"] = tr.ewm(alpha=1 / 14, adjust=False, min_periods=14).mean()
    return df.dropna().reset_index(drop=True)


def get_frame(ex, sym, tf):
    key = (ex.id, sym, tf)
    ts = now_ms()
    hit = FRAME_CACHE.get(key)
    if hit and ts < hit[0]:
        return hit[1]
    rows = ex.fetch_ohlcv(sym, timeframe=tf, limit=FRAME_LIMIT)
    df = prepare(rows, tf, ts)
    step = TF_MS[tf]
    fresh = (not df.empty) and int(df.ts.iloc[-1]) >= (ts // step - 1) * step
    expire = (ts // step + 1) * step + CANDLE_DELAY_MS if fresh else ts + 5_000
    FRAME_CACHE[key] = (expire, df)
    return df


# ----------------------------- ZONES (FVG / OB) -----------------------------

def make_zone(side, kind, tf, bottom, top, low, high, formed, atr):
    if not (bottom < top and high > low):
        return None
    return {"side": side, "kind": kind, "tf": tf, "bottom": float(bottom), "top": float(top),
            "L": float(low), "H": float(high), "formed": int(formed), "atr": float(atr)}


def find_zones(df, tf):
    """Зоны FVG и OB, сформированные внутри lookback-окна."""
    zones = []
    if len(df) < 15:
        return zones
    o, h, l, c = (df[k].to_numpy(float) for k in ("open", "high", "low", "close"))
    ts, atr = df.ts.to_numpy(), df.atr.to_numpy(float)
    tf_ms = TF_MS[tf]
    start = max(12, len(df) - ZONE_LOOKBACK[tf])

    def leg(side, i):
        """Импульс от начала до конца: LONG - от минимума за IMPULSE_LEG_BARS до i до максимума после него."""
        lo_w = max(0, i - IMPULSE_LEG_BARS)
        if side == "LONG":
            k = lo_w + int(np.argmin(l[lo_w:i + 1]))
            return float(l[k]), float(h[k:].max())
        k = lo_w + int(np.argmax(h[lo_w:i + 1]))
        return float(l[k:].min()), float(h[k])

    for i in range(start, len(df)):
        a, b = i - 2, i - 1
        if not np.isfinite(atr[b]) or atr[b] <= 0:
            continue
        formed = int(ts[i]) + tf_ms
        atr_v = atr[b]

        # FVG: разрыв между свечами a и i, средняя свеча b - импульс
        imp = (h[b] - l[b]) >= IMPULSE_ATR * atr_v
        if imp and c[b] > o[b] and l[i] > h[a]:
            z = make_zone("LONG", "FVG", tf, h[a], l[i], *leg("LONG", i), formed, atr_v)
            zones.append(z)
        if imp and c[b] < o[b] and h[i] < l[a]:
            z = make_zone("SHORT", "FVG", tf, h[i], l[a], *leg("SHORT", i), formed, atr_v)
            zones.append(z)

        # OB: свеча i - импульс, пробивший структуру; зона = последняя противоположная свеча перед ним
        disp = (h[i] - l[i]) >= IMPULSE_ATR * atr[i] if np.isfinite(atr[i]) else False
        if disp and c[i] > o[i] and c[i] > h[max(0, i - 10):i].max():
            for j in range(i - 1, max(0, i - 6), -1):
                if c[j] < o[j]:
                    z = make_zone("LONG", "OB", tf, l[j], h[j], *leg("LONG", i), formed, atr[i])
                    zones.append(z)
                    break
        if disp and c[i] < o[i] and c[i] < l[max(0, i - 10):i].min():
            for j in range(i - 1, max(0, i - 6), -1):
                if c[j] > o[j]:
                    z = make_zone("SHORT", "OB", tf, l[j], h[j], *leg("SHORT", i), formed, atr[i])
                    zones.append(z)
                    break
    return [z for z in zones if z]


def zone_alive(z, df):
    """Зона отработана, если после её формирования закрытие прошло через неё целиком."""
    after = df[df.ts >= z["formed"]]
    if after.empty:
        return True
    if z["side"] == "LONG":
        return not (after.close < z["bottom"]).any()
    return not (after.close > z["top"]).any()


def zone_key(z):
    return f"{z['side']}|{z['kind']}|{z['tf']}|{z['bottom']:.8g}|{z['top']:.8g}"


# ----------------------------- ENTRY + FIB LEVELS -----------------------------

def entry_edge(z):
    """Лимитка на краю зоны, ближайшем к цене: LONG - верх зоны, SHORT - низ зоны."""
    return float(z["top"]) if z["side"] == "LONG" else float(z["bottom"])


def touched_since(df, z):
    """Касалась ли цена зоны после её формирования, по закрытым свечам df."""
    if df is None or df.empty:
        return False
    after = df[df.ts >= z["formed"]]
    if after.empty:
        return False
    if z["side"] == "LONG":
        return bool((after.low <= z["top"]).any())
    return bool((after.high >= z["bottom"]).any())


def zone_untouched(z, h1, m15):
    """Не касалась: проверяем закрытые 1H-свечи и 15m-свечи (включая текущий час)."""
    return not (touched_since(h1, z) or touched_since(m15, z))


def trend_4h(df):
    """Структура 4H по подтверждённым фракталам (k=2): UP - последние хаи и лои растут (HH/HL),
    DOWN - падают (LH/LL), иначе None."""
    if df is None or len(df) < 20:
        return None
    h, l = df.high.to_numpy(float), df.low.to_numpy(float)
    n = len(h)
    highs, lows = [], []
    for i in range(max(2, n - 80), n - 2):
        if h[i] == h[i - 2:i + 3].max():
            highs.append(h[i])
        if l[i] == l[i - 2:i + 3].min():
            lows.append(l[i])
    if len(highs) < 2 or len(lows) < 2:
        return None
    if highs[-1] > highs[-2] and lows[-1] > lows[-2]:
        return "UP"
    if highs[-1] < highs[-2] and lows[-1] < lows[-2]:
        return "DOWN"
    return None


def build_trade(z, entry, atr1h, opp):
    """Стоп от входа на SL_ATR_MULT * ATR(1H). Цели - края противоположных зон 4H:
    TP1 - ближний край ближайшей зоны, TP2 - дальний край следующей. Обе не ниже RR."""
    risk = SL_ATR_MULT * atr1h
    if not np.isfinite(risk) or risk <= 0:
        return None
    risk_pct = risk / entry * 100
    if risk_pct > MAX_STOP_PCT:
        return None
    up = z["side"] == "LONG"
    sl = entry - risk if up else entry + risk
    if up:
        zones = sorted([oz for oz in opp if oz["bottom"] > entry], key=lambda oz: oz["bottom"])
    else:
        zones = sorted([oz for oz in opp if oz["top"] < entry], key=lambda oz: -oz["top"])
    targets = []
    for oz in zones:
        if not targets:
            price = oz["bottom"] if up else oz["top"]      # ближний край
            need = TP1_MIN_RR
        else:
            price = oz["top"] if up else oz["bottom"]      # дальний край
            need = MIN_RR
        rr = abs(price - entry) / risk
        if rr >= need:
            targets.append({"fib": f"{oz['side']} {oz['kind']} {oz['tf']}", "price": price, "rr": rr})
        if len(targets) == 2:
            break
    if not targets:
        return None
    return {"sl": sl, "risk": risk, "risk_pct": risk_pct, "tps": targets}


# ----------------------------- SIGNALS -----------------------------

def open_count(state):
    return sum(1 for s in state["signals"].values() if s["status"] in ("PENDING", "ACTIVE"))


def coin_key(sym):
    """Монета одна на всех биржах: BTC/USDT:USDT на MEXC и BingX - это одна монета."""
    return "coin:" + sym.split("/")[0].upper()


def has_open(state, ex_name, sym):
    # уже есть открытый лимит или сделка по этой монете (на любой бирже)
    return any(s["status"] in ("PENDING", "ACTIVE") and coin_key(s["symbol"]) == coin_key(sym)
               for s in state["signals"].values())


def cooldown(state, ex_name, sym):
    stamp = state["last_signal"].get(coin_key(sym))
    return bool(stamp) and (now_ms() - stamp) < COIN_COOLDOWN_HOURS * 3_600_000


def fmt(x):
    return f"{float(x):.8g}"


def make_signal(ex_name, sym, z, entry, trade, created):
    sid = hashlib.sha1(f"{ex_name}:{sym}:{zone_key(z)}".encode()).hexdigest()[:8] + f"_{created // 1000}"
    return {
        "id": sid, "exchange": ex_name, "symbol": sym, "side": z["side"],
        "kind": z["kind"], "tf": z["tf"], "zone_bottom": z["bottom"], "zone_top": z["top"],
        "L": z["L"], "H": z["H"], "zone_key": zone_key(z),
        "entry": entry, "sl": trade["sl"], "sl_cur": trade["sl"], "risk": trade["risk"],
        "risk_pct": trade["risk_pct"], "tps": trade["tps"],
        "created_ms": created, "expires_ms": created + int(ENTRY_TTL_HOURS * 3_600_000),
        "checked_ts": created - 60_000, "valid_from": (created // 60_000 + 1) * 60_000,
        "status": "PENDING", "entered": False, "entry_ts": None,
        "tp1_hit": False, "realized_r": 0.0,
        "closed_ms": None, "outcome": None, "net_r": None, "minutes": None, "last_price": entry,
    }


def signal_message(s, ex=None):
    """Короткая сводка сетапа."""
    def p(v):
        try:
            return ex.price_to_precision(s["symbol"], v)
        except Exception:
            return fmt(v)
    up = s["side"] == "LONG"
    base = str(s["symbol"]).split("/")[0]
    lines = [
        f"{'🟢 LONG' if up else '🔴 SHORT'} · {base}/USDT · {s['exchange'].upper()} · No:{s.get('no', '?')}",
        f"📥 Лимитка {p(s['entry'])}",
    ]
    for i, t in enumerate(s["tps"], 1):
        lines.append(f"🎯 TP{i} {p(t['price'])} · {t['rr']:.1f}R")
    lines.append(f"🛑 Стоп {p(s['sl'])} · -1R")
    return "\n".join(lines)


def sig_link(s):
    """Короткая ссылка на сообщение сигнала в Telegram. Работает для супергруппы (chat id -100...)."""
    mid = s.get("tg_msg_id")
    if not mid or not str(TG_CHAT).startswith("-100"):
        return None
    return f"https://t.me/c/{str(TG_CHAT)[4:]}/{mid}"


def fill_text(s):
    lines = [f"✅ Исполнена лимитка No:{s.get('no', '?')} · {s['symbol'].split(':')[0]} {s['side']}"]
    link = sig_link(s)
    if link:
        lines.append(f"🔗 {link}")
    return "\n".join(lines)


def realized_fee_r(s):
    return 2 * FEE_PCT / s["risk_pct"]


def close(s, outcome, exit_r, ts):
    s["status"] = "CLOSED"
    s["outcome"] = outcome
    s["closed_ms"] = ts
    s["minutes"] = round((ts - s["created_ms"]) / 60_000, 1)
    if s["entered"]:
        s["net_r"] = round(s["realized_r"] + exit_r - realized_fee_r(s), 3)
        s["realized_r"] = round(s["realized_r"] + exit_r, 3)
    else:
        s["net_r"] = 0.0
        s["realized_r"] = 0.0
    journal_write(s)


def journal_write(s):
    try:
        JOURNAL_FILE.parent.mkdir(parents=True, exist_ok=True)
        cols = ["id", "created", "closed", "exchange", "symbol", "side", "kind", "tf", "entry", "sl",
                "tp1", "tp2", "risk_pct", "entered", "outcome", "gross_r", "net_r", "minutes",
                "created_ms", "tp1_hit", "no"]
        # если журнал со старой шапкой - сохраняем его в сторону, чтобы строки не съехали
        if JOURNAL_FILE.exists() and JOURNAL_FILE.stat().st_size > 0:
            with JOURNAL_FILE.open(encoding="utf-8") as fh:
                header = fh.readline().strip().split(",")
            if header != cols:
                JOURNAL_FILE.rename(JOURNAL_FILE.with_name(JOURNAL_FILE.stem + "_old.csv"))
        tps = s.get("tps") or [{}, {}]
        row = {
            "created_ms": s["created_ms"], "tp1_hit": int(bool(s.get("tp1_hit"))), "no": s.get("no", ""),
            "id": s["id"], "created": hhmm(s["created_ms"]),
            "closed": hhmm(s["closed_ms"]) if s.get("closed_ms") else "",
            "exchange": s["exchange"], "symbol": s["symbol"], "side": s["side"], "kind": s["kind"],
            "tf": s["tf"], "entry": fmt(s["entry"]), "sl": fmt(s["sl"]),
            "tp1": fmt(tps[0]["price"]) if tps and tps[0].get("price") else "",
            "tp2": fmt(tps[1]["price"]) if len(tps) > 1 and tps[1].get("price") else "",
            "risk_pct": round(s["risk_pct"], 4), "entered": int(bool(s["entered"])),
            "outcome": s["outcome"], "gross_r": round(s["realized_r"], 3),
            "net_r": s["net_r"], "minutes": s["minutes"],
        }
        new = not JOURNAL_FILE.exists() or JOURNAL_FILE.stat().st_size == 0
        with JOURNAL_FILE.open("a", newline="", encoding="utf-8") as fh:
            w = csv.DictWriter(fh, fieldnames=cols)
            if new:
                w.writeheader()
            w.writerow(row)
    except OSError:
        log.exception("journal write failed")


def result(s, title):
    return (f"{title}\n{s['symbol']} {s['side']} ({s['exchange'].upper()})\n"
            f"Итог: {s['net_r']:+.2f}R с комиссиями | в сделке {s['minutes']:.0f} мин")


def advance(s, candles, ts_now):
    """
    Прогон 1m-свечей. PENDING: ждём касания лимита. Свеча исполнения стоп проверяет, TP - нет.
    ACTIVE: стоп/TP1/безубыток/TP2 как раньше. Возвращает список сообщений.
    """
    msgs = []
    up = s["side"] == "LONG"
    entry, risk = s["entry"], s["risk"]
    tp1 = s["tps"][0]
    tp2 = s["tps"][1] if len(s["tps"]) > 1 else None
    for ts, _o, high, low, cl in candles:
        if s["status"] == "CLOSED":
            break
        if ts < s["valid_from"] or ts <= s["checked_ts"]:
            continue
        s["last_price"] = cl

        if s["status"] == "PENDING":
            filled = (low <= entry) if up else (high >= entry)
            if not filled:
                s["checked_ts"] = ts
                continue
            s["status"] = "ACTIVE"
            s["entered"] = True
            s["entry_ts"] = ts
            msgs.append(fill_text(s))
            stop_now = (low <= s["sl_cur"]) if up else (high >= s["sl_cur"])
            if stop_now:                     # исполнение и стоп в одной свече - считаем стоп
                close(s, "SL", -1.0, ts)
                msgs.append(result(s, "🛑 STOP"))
                break
            s["checked_ts"] = ts
            continue

        if not s["tp1_hit"]:
            stop_hit = (low <= s["sl_cur"]) if up else (high >= s["sl_cur"])
            tp_hit = ((high >= tp1["price"]) if up else (low <= tp1["price"])) and ts > s["entry_ts"]
            if stop_hit:
                close(s, "SL", -1.0, ts)
                msgs.append(result(s, "🛑 STOP"))
                break
            if tp_hit:
                s["tp1_hit"] = True
                s["realized_r"] += TP1_SHARE * tp1["rr"]
                s["sl_cur"] = entry
                msgs.append(f"🎯 TP1 {s['symbol']} {s['side']}: закрыто {TP1_SHARE * 100:.0f}% "
                            f"(+{TP1_SHARE * tp1['rr']:.2f}R). Стоп в безубыток: {fmt(entry)}")
        else:
            be_hit = (low <= s["sl_cur"]) if up else (high >= s["sl_cur"])
            tp2_hit = (tp2 is not None) and ts > s["entry_ts"] and (
                (high >= tp2["price"]) if up else (low <= tp2["price"]))
            if be_hit:
                close(s, "BE", 0.0, ts)
                msgs.append(result(s, "🟰 БЕЗУБЫТОК после TP1"))
                break
            if tp2_hit:
                s["realized_r"] += (1 - TP1_SHARE) * tp2["rr"]
                close(s, "TP2", 0.0, ts)
                msgs.append(result(s, "🏁 TP2"))
                break
        s["checked_ts"] = ts

    if s["status"] == "PENDING" and ts_now > s["expires_ms"]:
        close(s, "EXPIRED", 0.0, ts_now)
        msgs.append(f"⌛ Лимитка No:{s.get('no', '?')} снята: не исполнена за {ENTRY_TTL_HOURS:g} ч · "
                    f"{s['symbol'].split(':')[0]} {s['side']}")
    elif s["status"] == "ACTIVE" and ts_now > s["entry_ts"] + TRADE_TTL_HOURS * 3_600_000:
        mark = (s["last_price"] - entry) / risk if up else (entry - s["last_price"]) / risk
        remaining = 1.0 - (TP1_SHARE if s["tp1_hit"] else 0.0)
        close(s, "TIMEOUT", mark * remaining, ts_now)
        msgs.append(result(s, "⏱ ВЫХОД ПО ВРЕМЕНИ"))
    return msgs


def tg_delete(message_id):
    """Удаляет сообщение в группе.
    'ok' - удалено (или его уже нет); 'manual' - бот не может удалить (нет прав / старше 48 ч), нужно вручную;
    'retry' - временная ошибка, попробуем на следующем запуске."""
    if not TG_TOKEN or not TG_CHAT or not message_id:
        return "ok"
    try:
        r = requests.post(
            f"https://api.telegram.org/bot{TG_TOKEN}/deleteMessage",
            json={"chat_id": TG_CHAT, "message_id": int(message_id)},
            timeout=15,
        )
        data = r.json() if r.content else {}
        if data.get("ok"):
            return "ok"
        desc = str(data.get("description", "")).lower()
        if "not found" in desc:
            return "ok"                       # уже удалено вручную
        if "can't be deleted" in desc or "rights" in desc or "forbidden" in desc or r.status_code == 403:
            return "manual"
        return "retry"
    except Exception:
        log.warning("Telegram delete failed for %s", message_id)
        return "retry"


def monitor(state, exchanges):
    changed = False
    t = now_ms()
    for s in list(state["signals"].values()):
        if s["status"] in ("PENDING", "ACTIVE"):
            ex = exchanges.get(s["exchange"])
            if ex is not None:
                try:
                    since = max(s["checked_ts"], s["valid_from"] - 60_000)
                    candles = ex.fetch_ohlcv(s["symbol"], timeframe="1m", since=since, limit=300) or []
                    candles = [[int(c[0]), float(c[1]), float(c[2]), float(c[3]), float(c[4])] for c in candles
                               if c[0] is not None and c[0] + 60_000 <= t]
                    texts = advance(s, candles, t)
                    if s["status"] in ("PENDING", "ACTIVE"):
                        for text in texts:
                            mid = telegram(text, reply_to=s.get("tg_msg_id"))
                            if mid:
                                s.setdefault("tg_replies", []).append(mid)
                    changed = True
                except Exception as exc:
                    log.warning("monitor %s %s: %s", s["exchange"], s["symbol"], exc)
        # сделка закрыта (SL, TP2, BE, TIMEOUT) или лимитка снята (EXPIRED): удаляем сигнал и все ответы к нему
        if s["status"] not in ("PENDING", "ACTIVE") and not s.get("tg_cleaned"):
            s["tg_del"] = ([s["tg_msg_id"]] if s.get("tg_msg_id") else []) + list(s.get("tg_replies", []))
            s["tg_cleaned"] = True
            changed = True
        if s.get("tg_del"):
            left, manual = [], []
            for m in s["tg_del"]:
                res = tg_delete(m)
                if res == "retry":
                    left.append(m)                # повторим на следующем запуске
                elif res == "manual":
                    manual.append(m)
            s["tg_del"] = left
            if manual and not s.get("tg_manual_sent"):
                # бот не может удалить сам - просим удалить вручную (ссылка на сигнал)
                link = sig_link(s)
                telegram(f"⚠️ Не смог удалить сообщения сделки No:{s.get('no', '?')}. "
                         f"Удалите вручную" + (f": {link}" if link else "."))
                s["tg_manual_sent"] = True
            changed = True
    if changed:
        save_state(state)


# ----------------------------- SCAN -----------------------------

def scan_exchange(ex, state):
    name = ex.id.lower()
    try:
        symbols = symbols_cached(ex)
    except Exception as exc:
        log.error("%s: нет списка монет: %s", name, exc)
        return
    counts = {"монет": len(symbols), "зон": 0, "не тронуто": 0, "сигналов": 0, "отказов": 0}
    for sym in symbols:
        try:
            m15 = get_frame(ex, sym, "15m")
            if m15.empty:
                continue
            last = int(m15.ts.iloc[-1])
            if SCANNED.get((name, sym)) == last:
                continue                              # новая 15m-свеча ещё не была проверена
            SCANNED[(name, sym)] = last
            RUN["checked"].add((name, sym))
            h1 = get_frame(ex, sym, "1h")
            h4 = get_frame(ex, sym, "4h")
            if h1.empty or h4.empty:
                continue
            zones = [z for z in find_zones(h4, "4h") if zone_alive(z, h4)]
            counts["зон"] += len(zones)
            RUN["zones"] += len(zones)
            if not zones or has_open(state, name, sym) or cooldown(state, name, sym):
                continue
            if MAX_OPEN_SIGNALS > 0 and open_count(state) >= MAX_OPEN_SIGNALS:   # 0 = без ограничений
                break
            trend = trend_4h(h4)
            atr1h = float(h1.atr.iloc[-1])
            for z in sorted(zones, key=lambda x: -x["formed"]):
                if trend != ("UP" if z["side"] == "LONG" else "DOWN"):
                    continue                          # против тренда 4H - сигнала нет
                key = f"{name}:{sym}:{zone_key(z)}"
                if key in state["used_zones"]:
                    continue
                state["used_zones"][key] = now_ms()   # зону проверили один раз
                if not zone_untouched(z, h1, m15):
                    continue                          # цена уже касалась зоны - сетап отпадает
                counts["не тронуто"] += 1
                entry = entry_edge(z)
                opp = [oz for oz in zones if oz["side"] != z["side"]]
                trade = build_trade(z, entry, atr1h, opp)
                if trade is None:
                    counts["отказов"] += 1
                    continue
                sig = make_signal(name, sym, z, entry, trade, now_ms())
                state["seq"] = int(state.get("seq", 0)) + 1
                sig["no"] = state["seq"]
                state["signals"][sig["id"]] = sig
                state["last_signal"][coin_key(sym)] = now_ms()
                counts["сигналов"] += 1
                RUN["new"] += 1
                save_state(state)
                tg_id = telegram(signal_message(sig, ex))
                if tg_id:
                    sig["tg_msg_id"] = tg_id     # сюда будем отвечать при исполнении/стопе/TP
                    save_state(state)
                log.info("SIGNAL %s %s %s %s/%s limit=%s", name, sym, z["side"], z["kind"], z["tf"], fmt(entry))
                break
        except ccxt.NetworkError as exc:
            log.warning("%s %s network: %s", name, sym, exc)
        except ccxt.ExchangeError as exc:
            log.warning("%s %s exchange: %s", name, sym, exc)
        except Exception:
            log.exception("%s %s scan failed", name, sym)
    log.info("Итог скана %s: %s", name, ", ".join(f"{k}={v}" for k, v in counts.items()))


def purge(state):
    cutoff = now_ms() - 3 * 86_400_000
    state["used_zones"] = {k: v for k, v in state["used_zones"].items() if v > cutoff}
    # удаляем только закрытые сигналы старше 3 суток; ожидающие лимитки и сделки в работе не трогаем
    for sid in [k for k, s in state["signals"].items()
                if s["status"] not in ("PENDING", "ACTIVE") and s.get("closed_ms") and s["closed_ms"] < cutoff]:
        del state["signals"][sid]


# ----------------------------- STATS -----------------------------

def stats_text():
    if not JOURNAL_FILE.exists():
        return "📈 Журнал пуст."
    df = pd.read_csv(JOURNAL_FILE)
    if df.empty:
        return "📈 Журнал пуст."
    expired = int((df.outcome == "EXPIRED").sum())
    df = df[df.outcome != "EXPIRED"] if "outcome" in df else df       # лимит без входа - не сделка
    if df.empty:
        return f"📈 Исполненных сделок пока нет. Лимитов не исполнено: {expired}."
    n = len(df)
    r = pd.to_numeric(df.net_r, errors="coerce")
    wins = int((r > 0).sum())
    lines = [f"📈 Сделок: {n} | прибыльных {wins} ({wins / n * 100:.0f}%)",
             f"Средний net R {r.mean():+.2f} | сумма {r.sum():+.1f}R | не исполнено лимитов: {expired}"]
    for outcome, grp in df.groupby("outcome"):
        lines.append(f"• {outcome}: {len(grp)} сд., ср. {pd.to_numeric(grp.net_r, errors='coerce').mean():+.2f}R")
    return "\n".join(lines)


# ----------------------------- WEEKLY REPORT -----------------------------

WEEKLY_HOUR = int(cfg("WEEKLY_REPORT_HOUR", "20"))     # воскресенье, с этого часа (по TIMEZONE)


def _rr(df, col):
    """Средний RR до цели col (tp1/tp2) по сделкам журнала: |цель - вход| / |стоп - вход|."""
    price = pd.to_numeric(df[col], errors="coerce")
    entry = pd.to_numeric(df.entry, errors="coerce")
    sl = pd.to_numeric(df.sl, errors="coerce")
    rr = (price - entry).abs() / (sl - entry).abs()
    rr = rr.replace([float("inf")], float("nan")).dropna()
    return float(rr.mean()) if len(rr) else 0.0


def weekly_text(state, days=7):
    if not JOURNAL_FILE.exists() or JOURNAL_FILE.stat().st_size == 0:
        return f"📊 Недельный отчёт за {days} дн.: журнал пуст."
    df = pd.read_csv(JOURNAL_FILE)
    since = max(now_ms() - days * 86_400_000, int(state.get("reset_ms", 0) or 0))
    df = df[pd.to_numeric(df.created_ms, errors="coerce") >= since]
    if df.empty:
        return f"📊 Недельный отчёт за {days} дн.: сигналов не было."
    expired = int((df.outcome == "EXPIRED").sum())
    trades = df[pd.to_numeric(df.entered, errors="coerce") == 1]
    n = len(trades)
    lines = [
        f"📊 {BOT_NAME}: недельный отчёт за {days} дн.",
        f"Сигналов: {len(df)} | лимиток не исполнено: {expired}",
        f"Открыто сделок: {n}",
    ]
    if n:
        r = pd.to_numeric(trades.net_r, errors="coerce").fillna(0)
        tp1 = int((pd.to_numeric(trades.tp1_hit, errors="coerce") == 1).sum())
        tp2 = int((trades.outcome == "TP2").sum())
        sl = int((trades.outcome == "SL").sum())
        be = int((trades.outcome == "BE").sum())
        tmo = int((trades.outcome == "TIMEOUT").sum())
        wins = int((r > 0).sum())
        lines += [
            f"TP1: {tp1} | TP2: {tp2}",
            f"SL: {sl} | BE после TP1: {be} | закрыто по времени: {tmo}",
            f"Прибыльных: {wins} из {n} ({wins / n * 100:.0f}%)",
            f"Средний RR до TP1: {_rr(trades, 'tp1'):.2f} | до TP2: {_rr(trades, 'tp2'):.2f}",
            f"Итог: {r.sum():+.2f}R с комиссией, средний {r.mean():+.2f}R на сделку",
            "",
            "По сделкам:",
        ]
        by_time = trades.assign(_r=r.values).sort_values("created_ms")
        for _, x in by_time.iterrows():
            lines.append(f"• {str(x.symbol).split('/')[0]} {x.side} · {x._r:+.1f}R")
    return "\n".join(lines)


def weekly_check(state):
    """Раз в неделю: в воскресенье после WEEKLY_HOUR отправляет отчёт. Ключ недели не даёт отправить дважды."""
    now = datetime.now(TZ)
    if now.weekday() != 6 or now.hour < WEEKLY_HOUR:
        return
    key = now.strftime("%G-W%V")
    if state.get("weekly_sent") == key:
        return
    try:
        telegram(weekly_text(state))
    except Exception:
        log.exception("weekly report failed")
    state["weekly_sent"] = key
    save_state(state)


# ----------------------------- RUN REPORT -----------------------------

def run_summary():
    """Отчёт в Telegram в конце каждого запуска: что проверено и что сейчас в работе."""
    state = STATE_REF.get("state")
    if state is None:
        return
    # итог запуска раз в сутки, в час REPORT_HOUR по TIMEZONE (например 21:00)
    now_local = datetime.now(TZ)
    today = now_local.strftime("%Y-%m-%d")
    if now_local.hour != REPORT_HOUR or state.get("report_day") == today:
        return
    state["report_day"] = today
    try:
        save_state(state)
    except Exception:
        log.exception("state save before report failed")
    try:
        sigs = list(state.get("signals", {}).values())
        pending = sum(1 for x in sigs if x.get("status") == "PENDING")
        active = sum(1 for x in sigs if x.get("status") == "ACTIVE")
        by_ex = Counter(ex for ex, _ in RUN["checked"])
        per_ex = ", ".join(f"{k} {v}" for k, v in sorted(by_ex.items())) or "нет"
        act_lines = [f"• No:{x.get('no', '?')} {str(x.get('symbol', '?')).split(':')[0]} {x.get('side', '')} "
                     f"· вход {fmt(x['entry']) if x.get('entry') is not None else '?'}"
                     for x in sigs if x.get("status") == "ACTIVE"]
        start = RUN["start"] or now_ms()
        telegram(
            f"🧾 {BOT_NAME}: итог запуска {hhmm(start)} – {hhmm(now_ms())}\n"
            f"Проверено монет: {len(RUN['checked'])} ({per_ex})\n"
            f"Найдено зон: {RUN['zones']} | новых лимиток: {RUN['new']}\n"
            f"⏳ Ожидают лимитку: {pending}\n"
            f"📈 В работе сделок: {active}" + ("\n" + "\n".join(act_lines) if act_lines else "")
        )
    except Exception:
        log.exception("run summary failed")


# ----------------------------- MAIN -----------------------------

def main():
    if len(sys.argv) > 1 and sys.argv[1] == "stats":
        print(stats_text())
        return
    log.info("Smart bot 2.0 starting | exchanges=%s | zones=4h, trend=4h, entry=1h", EXCHANGE_NAMES)
    state = load_state()
    exchanges = load_exchanges(state)
    if not exchanges:
        raise RuntimeError("Ни одна биржа не подключилась. Проверь ccxt и сеть.")
    # Одноразовый сброс поиска: меняете RESET_TOKEN в конфиге - бот начинает поиск с нуля один раз.
    if RESET_TOKEN and state.get("reset_token") != RESET_TOKEN:
        dropped = len(state["signals"])
        state["signals"] = {}          # все сигналы: лимитки и сделки
        state["used_zones"] = {}
        state["last_signal"] = {}
        state["seq"] = 0               # нумерация с No:1
        state["reset_ms"] = now_ms()   # недельный отчёт считает только с момента сброса
        state["reset_token"] = RESET_TOKEN
        save_state(state)
        log.info("Полный сброс (%s): удалено сигналов %d, нумерация с No:1", RESET_TOKEN, dropped)
        telegram(f"🔄 Полный сброс: удалено сигналов {dropped}. Поиск начат с нуля, нумерация с No:1.")
    if not state.get("started_ms"):
        state["started_ms"] = now_ms()
    STATE_REF["state"] = state
    RUN["start"] = now_ms()
    atexit.register(run_summary)
    while True:
        started = time.time()
        try:
            monitor(state, exchanges)
        except Exception:
            log.exception("monitor cycle failed")
        for ex in exchanges.values():
            try:
                scan_exchange(ex, state)
            except Exception:
                log.exception("exchange %s failed", ex.id)
        purge(state)
        weekly_check(state)
        save_state(state)
        if RUN_ONCE:
            break
        time.sleep(max(5, SCAN_SECONDS - (time.time() - started)))


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        log.info("Stopped by user")
