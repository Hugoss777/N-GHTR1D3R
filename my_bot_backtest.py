#!/usr/bin/env python3
"""
Мой бот, бэктест: откат по тренду от ликвидности.

Логика:
  1. Тренд 4H: последние два подтверждённых swing high и low растут (лонг) или падают (шорт),
     и цена по правильную сторону EMA200.
  2. Снятие ликвидности на 15m: цена уходит ниже последнего подтверждённого swing low и возвращается выше него.
  3. Импульс: свеча закрывается выше максимума после снятия, с диапазоном не меньше ATR.
  4. Лимитка на 50% импульса. Стоп за экстремум снятия минус буфер в ATR.
  5. TP1 - ближайший подтверждённый swing high над входом (RR не ниже TP1_MIN_RR), закрываем 50%, стоп в безубыток.
     TP2 - 2.5R. Таймаут по времени.

Запуск:
  python my_bot_backtest.py --synthetic          # проверка на случайных данных, сеть не нужна
  EX=mexc SYMBOLS=BTC/USDT:USDT,SOL/USDT:USDT DAYS=730 python my_bot_backtest.py   # реальная история
"""
import os
import io
import sys
import time
import argparse
import contextlib
from pathlib import Path

import numpy as np
import pandas as pd

CFG = dict(
    EX=os.environ.get("EX", "mexc"),
    SYMBOLS=[s.strip() for s in os.environ.get(
        "SYMBOLS", "BTC/USDT:USDT,ETH/USDT:USDT,SOL/USDT:USDT").split(",") if s.strip()],
    DAYS=int(os.environ.get("DAYS", "730")),
    CACHE=Path(os.environ.get("CACHE", "data_cache")),
    OUT=Path(os.environ.get("OUT", "my_bot_trades.csv")),
    FRACTAL_K=2,          # swing подтверждается через 2 свечи с каждой стороны
    EMA_TREND=200,        # EMA на 4H
    ATR_N=14,
    SWEEP_WAIT=8,         # сколько свечей ждём импульс после снятия ликвидности
    LIMIT_WAIT=12,        # сколько свечей живёт лимитка
    LIMIT_FRAC=0.5,       # вход на 50% импульса
    STOP_BUF_ATR=0.2,
    IMPULSE_ATR=1.0,      # диапазон импульсной свечи не меньше N * ATR
    TP1_MIN_RR=1.0,
    TP2_R=2.5,
    TP1_SHARE=0.5,
    TIMEOUT_BARS=96,      # 96 свечей 15m = сутки
    MAX_STOP_PCT=5.0,
    FEE_PCT_SIDE=0.05,
    SLIP_PCT_SIDE=0.02,
)

MS_15M = 900_000
MS_4H = 14_400_000


def send_tg(text):
    """Отчёт в Telegram. Нужны TELEGRAM_TOKEN и TELEGRAM_CHAT_ID (секреты GitHub или переменные окружения)."""
    token, chat = os.environ.get("TELEGRAM_TOKEN"), os.environ.get("TELEGRAM_CHAT_ID")
    if not token or not chat:
        print("Telegram не настроен, отчёт только в логе")
        return
    import requests
    try:
        r = requests.post(f"https://api.telegram.org/bot{token}/sendMessage",
                          json={"chat_id": chat, "text": ("🧪 Бэктест моего бота\n" + text)[:4000]},
                          timeout=20)
        if r.status_code != 200:
            print(f"Telegram HTTP {r.status_code}: {r.text[:300]}")
    except Exception as exc:
        print(f"Telegram: ошибка отправки: {exc}")


# ----------------------------- ДАННЫЕ -----------------------------

def fetch_15m(symbol, days):
    """Историю 15m с биржи через ccxt, пачками по 1000 свечей."""
    import ccxt  # установка: pip install ccxt
    ex = getattr(ccxt, CFG["EX"])({"enableRateLimit": True, "options": {"defaultType": "swap"}})
    ex.load_markets()
    until = int(time.time() * 1000)
    since = until - days * 86_400_000
    rows = []
    while since < until:
        batch = ex.fetch_ohlcv(symbol, timeframe="15m", since=since, limit=1000)
        if not batch:
            break
        rows += batch
        nxt = batch[-1][0] + MS_15M
        if nxt <= since:
            break
        since = nxt
        time.sleep(max(0.05, getattr(ex, "rateLimit", 100) / 1000))
    df = pd.DataFrame(rows, columns=["ts", "open", "high", "low", "close", "volume"])
    return df.drop_duplicates("ts").sort_values("ts").reset_index(drop=True)


def load_15m(symbol):
    """Кэш в CSV, чтобы не качать историю при каждом запуске."""
    CFG["CACHE"].mkdir(parents=True, exist_ok=True)
    path = CFG["CACHE"] / f"{CFG['EX']}_{symbol.replace('/', '_').replace(':', '_')}_15m.csv"
    if path.exists():
        return pd.read_csv(path)
    df = fetch_15m(symbol, CFG["DAYS"])
    df.to_csv(path, index=False)
    return df


def synthetic_15m(seed, bars=6000):
    """Случайный ряд для проверки кода без сети."""
    rng = np.random.default_rng(seed)
    ret = rng.normal(0, 0.004, bars) + 0.00005
    close = 100 * np.exp(np.cumsum(ret))
    openp = np.r_[close[0], close[:-1]]
    spread = np.abs(rng.normal(0, 0.003, bars)) * close
    high = np.maximum(openp, close) + spread
    low = np.minimum(openp, close) - spread
    ts = np.arange(bars) * MS_15M + 1_700_000_000_000
    vol = rng.uniform(1, 10, bars)
    return pd.DataFrame({"ts": ts, "open": openp, "high": high, "low": low, "close": close, "volume": vol})


def to_4h(d15):
    """4H строим из 15m, чтобы не качать второй таймфрейм."""
    x = d15.copy()
    x["dt"] = pd.to_datetime(x["ts"], unit="ms")
    g = x.set_index("dt").resample("4h").agg(
        {"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"}).dropna()
    g = g.reset_index()
    g["ts"] = g["dt"].astype("int64") // 1_000_000
    return g[["ts", "open", "high", "low", "close", "volume"]].reset_index(drop=True)


# ----------------------------- ИНДИКАТОРЫ -----------------------------

def ema(x, n):
    return pd.Series(x).ewm(span=n, adjust=False).mean().to_numpy()


def atr(d, n):
    h, l, c = d["high"].to_numpy(), d["low"].to_numpy(), d["close"].to_numpy()
    prev_c = np.r_[c[0], c[:-1]]
    tr = np.maximum.reduce([h - l, np.abs(h - prev_c), np.abs(l - prev_c)])
    return pd.Series(tr).ewm(alpha=1 / n, adjust=False).mean().to_numpy()


def confirmed_swings(d, k):
    """Свинги: (индекс подтверждения, 'H' или 'L', цена). Свинг знаем только через k свечей после себя."""
    h, l = d["high"].to_numpy(), d["low"].to_numpy()
    out = []
    for i in range(k, len(d) - k):
        if h[i] == h[i - k:i + k + 1].max():
            out.append((i + k, "H", h[i]))
        if l[i] == l[i - k:i + k + 1].min():
            out.append((i + k, "L", l[i]))
    return sorted(out)


def trend_4h(d4):
    """Состояние тренда на каждой 4H свече: +1 вверх, -1 вниз, 0 неясно. Только по подтверждённым свингам."""
    c = d4["close"].to_numpy()
    e = ema(c, CFG["EMA_TREND"])
    sw = confirmed_swings(d4, CFG["FRACTAL_K"])
    state = np.zeros(len(d4), dtype=int)
    highs, lows, j = [], [], 0
    for t in range(len(d4)):
        while j < len(sw) and sw[j][0] <= t:
            _, typ, price = sw[j]
            (highs if typ == "H" else lows).append(price)
            j += 1
        if len(highs) >= 2 and len(lows) >= 2:
            up = highs[-1] > highs[-2] and lows[-1] > lows[-2] and c[t] > e[t]
            dn = highs[-1] < highs[-2] and lows[-1] < lows[-2] and c[t] < e[t]
            state[t] = 1 if up else (-1 if dn else 0)
    return state


# ----------------------------- СДЕЛКА -----------------------------

def simulate(d, f, entry, stop, tp1, tp2, risk):
    """Ведём сделку с свечи исполнения f. Возвращает (индекс выхода, результат в R без издержек)."""
    h, l, c = d["high"].to_numpy(), d["low"].to_numpy(), d["close"].to_numpy()
    share = CFG["TP1_SHARE"]
    rr1, rr2 = (tp1 - entry) / risk, (tp2 - entry) / risk
    tp1_hit, cur_stop, r = False, stop, 0.0
    end = min(len(d) - 1, f + CFG["TIMEOUT_BARS"])
    for k in range(f, end + 1):
        if l[k] <= cur_stop:                       # стоп в той же свече проверяем первым (консервативно)
            if not tp1_hit:
                return k, -1.0
            return k, r
        if k == f:                                 # в свече исполнения цели не считаем
            continue
        if not tp1_hit and h[k] >= tp1:
            tp1_hit, cur_stop = True, entry
            r += share * rr1
            continue
        if tp1_hit and h[k] >= tp2:
            return k, r + (1 - share) * rr2
    # таймаут: остаток закрываем по цене
    mark = (c[end] - entry) / risk
    return end, r + (mark * (1 - share) if tp1_hit else mark)


def run_symbol(symbol, d15):
    d4 = to_4h(d15)
    trend4 = trend_4h(d4)
    ts15_close = d15["ts"].to_numpy() + MS_15M
    ts4_close = d4["ts"].to_numpy() + MS_4H
    idx4 = np.searchsorted(ts4_close, ts15_close, side="right") - 1      # последняя закрытая 4H свеча
    trend = np.where(idx4 >= 0, trend4[np.clip(idx4, 0, None)], 0)

    d = d15.reset_index(drop=True)
    o, h, l, c = d["open"].to_numpy(), d["high"].to_numpy(), d["low"].to_numpy(), d["close"].to_numpy()
    atr15 = atr(d, CFG["ATR_N"])
    sw = confirmed_swings(d, CFG["FRACTAL_K"])
    lows_known, highs_known, j = [], [], 0
    setup, skip_to, trades = None, -1, []
    cost_pct = 2 * (CFG["FEE_PCT_SIDE"] + CFG["SLIP_PCT_SIDE"])

    for t in range(len(d)):
        while j < len(sw) and sw[j][0] <= t:
            _, typ, price = sw[j]
            (highs_known if typ == "H" else lows_known).append(price)
            j += 1
        if t <= skip_to or not np.isfinite(atr15[t]):
            continue

        # 1. снятие ликвидности вверх тренда
        if setup is None and trend[t] == 1 and lows_known:
            ref = lows_known[-1]
            if l[t] < ref and c[t] > ref:
                setup = {"sweep": t, "low": l[t], "hi": h[t]}
            continue

        # 2. ожидание импульса после снятия
        if setup is not None:
            if t - setup["sweep"] > CFG["SWEEP_WAIT"] or trend[t] != 1:
                setup = None
                continue
            impulse = (c[t] > o[t] and c[t] > setup["hi"]
                       and (h[t] - l[t]) >= CFG["IMPULSE_ATR"] * atr15[t])
            if not impulse:
                setup["low"] = min(setup["low"], l[t])
                setup["hi"] = max(setup["hi"], h[t])
                continue

            imp_low = setup["low"]
            imp_high = h[setup["sweep"]:t + 1].max()
            entry = imp_high - CFG["LIMIT_FRAC"] * (imp_high - imp_low)
            stop = imp_low - CFG["STOP_BUF_ATR"] * atr15[t]
            risk = entry - stop
            setup = None
            if risk <= 0 or risk / entry * 100 > CFG["MAX_STOP_PCT"]:
                continue
            tp1_cands = [p for p in highs_known if p > entry and (p - entry) / risk >= CFG["TP1_MIN_RR"]]
            if not tp1_cands:
                continue
            tp1 = min(tp1_cands)
            tp2 = entry + CFG["TP2_R"] * risk

            # лимитка: ждём касания, стоп до касания отменяет заявку
            fill = None
            for k in range(t + 1, min(len(d), t + 1 + CFG["LIMIT_WAIT"])):
                if l[k] <= stop:
                    break
                if l[k] <= entry:
                    fill = k
                    break
            if fill is None:
                continue
            exit_k, r_gross = simulate(d, fill, entry, stop, tp1, tp2, risk)
            cost_r = cost_pct / 100 * entry / risk
            trades.append({
                "symbol": symbol, "side": "LONG", "fill_ts": int(d.ts[fill]), "exit_ts": int(d.ts[exit_k]),
                "entry": entry, "stop": stop, "tp1": tp1, "tp2": tp2, "risk_pct": risk / entry * 100,
                "gross_r": r_gross, "net_r": r_gross - cost_r, "bars": exit_k - fill,
            })
            skip_to = exit_k
    return trades


# ----------------------------- ОТЧЁТ -----------------------------

def report(trades):
    if not trades:
        print("Сделок нет: проверьте данные или фильтры.")
        return
    df = pd.DataFrame(trades)
    n = len(df)
    wins = int((df.net_r > 0).sum())
    gross_win = df.loc[df.net_r > 0, "net_r"].sum()
    gross_loss = -df.loc[df.net_r < 0, "net_r"].sum()
    pf = gross_win / gross_loss if gross_loss > 0 else float("inf")
    cum = df.net_r.cumsum()
    max_dd = float((cum.cummax() - cum).max())
    print(f"Сделок: {n} | прибыльных {wins} ({wins / n * 100:.0f}%)")
    print(f"Ожидание: {df.net_r.mean():+.3f}R на сделку | сумма {df.net_r.sum():+.2f}R")
    print(f"Profit factor: {pf:.2f} | макс. просадка: {max_dd:.2f}R")
    print("По монетам:")
    for sym, g in df.groupby("symbol"):
        print(f"  {sym}: {len(g)} сд., ожидание {g.net_r.mean():+.3f}R, сумма {g.net_r.sum():+.2f}R")
    df.to_csv(CFG["OUT"], index=False)
    print(f"Сделки сохранены: {CFG['OUT']}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--synthetic", action="store_true", help="случайные данные, без сети")
    args = ap.parse_args()

    trades = []
    if args.synthetic:
        for seed, sym in enumerate(["SYN1", "SYN2", "SYN3"]):
            trades += run_symbol(sym, synthetic_15m(seed))
    else:
        for sym in CFG["SYMBOLS"]:
            try:
                d15 = load_15m(sym)
            except Exception as exc:
                print(f"{sym}: не удалось загрузить историю: {exc}", file=sys.stderr)
                continue
            if len(d15) < 2000:
                print(f"{sym}: мало данных ({len(d15)} свечей), пропуск", file=sys.stderr)
                continue
            trades += run_symbol(sym, d15)
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        report(trades)
    text = buf.getvalue()
    print(text, end="")
    send_tg(text)


if __name__ == "__main__":
    main()
