#!/usr/bin/env python3
"""
Daily stock watch: fetches live prices, computes deltas vs strikes,
and posts a structured-note status summary to Telegram.
"""
import html
import os
import sys
import time
import datetime
import pytz
import yfinance as yf
import requests

# ── Config ──────────────────────────────────────────────────────────────────

STRIKES = {
    "AMZN": 198.79,
    "GOOG": 302.02,
    "META": 639.29,
    "NVDA": 171.88,
}

# Structured note terms. At maturity, if the worst performer vs strike is
# more than TRIGGER_DROP below its strike, the note buys that one stock at
# strike × (1 − TRIGGER_DROP) with CAPITAL_USD.
NOTE = {
    "maturity": datetime.date(2027, 2, 16),
    "capital_sgd": 200_000,
    "capital_usd": 160_000,
    "trigger_drop": 0.10,   # buy event below −10% vs strike
    "upside_pct": 0.265,    # +26.5% reference level per stock
    "near_pct": 3.0,        # amber warning when within this % of the trigger
}

BOT_TOKEN = os.environ["TELEGRAM_BOT_TOKEN"]
CHAT_ID   = os.environ["TELEGRAM_CHAT_ID"]

# ── Earnings + analyst fetch ───────────────────────────────────────────────────

def fetch_earnings_data(ticker):
    """Return earnings date, days away, EPS estimate, and analyst consensus."""
    out = {"date": None, "days": None, "eps_est": None, "recommendation": None, "target": None,
           "target_low": None, "target_high": None, "analyst_count": None}
    try:
        t = yf.Ticker(ticker)
        info = t.info or {}

        earnings_ts = info.get("earningsTimestamp") or info.get("earningsTimestampStart")
        if earnings_ts:
            ed = datetime.datetime.fromtimestamp(int(earnings_ts), tz=datetime.timezone.utc).date()
            days = (ed - datetime.date.today()).days
            if -3 <= days <= 90:
                out["date"] = ed
                out["days"] = days

        out["recommendation"] = info.get("recommendationKey") or None
        out["target"] = info.get("targetMeanPrice") or None
        out["target_low"] = info.get("targetLowPrice") or None
        out["target_high"] = info.get("targetHighPrice") or None
        out["analyst_count"] = info.get("numberOfAnalystOpinions") or None

        try:
            trend = t.eps_trend
            if trend is not None and not trend.empty and "0q" in trend.index:
                est = trend.loc["0q", "current"]
                if est and str(est) not in ("nan", "None"):
                    out["eps_est"] = float(est)
        except Exception:
            pass
    except Exception:
        pass
    return out

# ── Entry / stop level computation ────────────────────────────────────────────

def _atr(df, window=14):
    high = df["High"].astype(float)
    low  = df["Low"].astype(float)
    prev = df["Close"].astype(float).shift(1)
    tr = pandas_concat([high - low, (high - prev).abs(), (low - prev).abs()], axis=1).max(axis=1)
    return float(tr.ewm(alpha=1 / window, adjust=False).mean().iloc[-1])

def _rsi(series, window=14):
    import pandas as pd
    delta = series.diff()
    gain = delta.clip(lower=0).ewm(alpha=1 / window, adjust=False).mean()
    loss = (-delta.clip(upper=0)).ewm(alpha=1 / window, adjust=False).mean()
    rs = gain / loss.replace(0, pd.NA)
    return float((100 - 100 / (1 + rs)).iloc[-1])

def fetch_levels(ticker, analyst_target=None):
    """
    Compute entry_low, entry_high, stop for a ticker using price history.
    Returns dict with keys: entry_low, entry_high, stop, target, screen.
    """
    import pandas as pd
    try:
        df = yf.download(ticker, period="1y", auto_adjust=True, progress=False)
        if df is None or df.empty or len(df) < 60:
            return None
        if isinstance(df.columns, pd.MultiIndex):
            df.columns = df.columns.get_level_values(0)
        df = df.dropna(subset=["Close"])
        close  = df["Close"].astype(float)
        last   = float(close.iloc[-1])
        sma20  = float(close.rolling(20).mean().iloc[-1])
        sma50  = float(close.rolling(50).mean().iloc[-1])
        sma200 = float(close.rolling(200).mean().iloc[-1]) if len(close) >= 200 else None
        high52 = float(close.tail(252).max())
        rsi14  = _rsi(close)
        atr14  = _atr(df)

        # Pick the most relevant screen and derive levels
        screen = None
        entry_low = entry_high = stop = None

        if sma200 and last > sma200 and rsi14 < 35 and abs(last / sma50 - 1) <= 0.05:
            screen = "oversold_pullback"
            entry_low  = round(last - 0.25 * atr14, 2)
            entry_high = round(last + 0.25 * atr14, 2)
            stop       = round(sma200 * 0.98, 2)

        elif sma200 and sma20 > sma50 > sma200 and 55 <= rsi14 <= 70 and last > sma20:
            screen = "momentum_continuation"
            entry_low  = round(sma20 * 0.99, 2)
            entry_high = round(sma20 * 1.015, 2)
            stop       = round(sma50 * 0.98, 2)

        elif last >= high52 * 0.99:
            screen = "breakout"
            entry_low  = round(high52 * 0.99, 2)
            entry_high = round(high52 * 1.01, 2)
            stop       = round(high52 * 0.95, 2)

        elif sma200 and last > sma200 and 40 < rsi14 < 55:
            screen = "uptrend_cooling"
            entry_low  = round(sma50 * 0.99, 2)
            entry_high = round(sma50 * 1.01, 2)
            stop       = round(sma200 * 0.98, 2)

        else:
            # Fallback: bracket current price by ±0.5 ATR; stop 1.5 ATR below
            screen = "current_level"
            entry_low  = round(last - 0.5 * atr14, 2)
            entry_high = round(last + 0.5 * atr14, 2)
            stop       = round(last - 1.5 * atr14, 2)

        # Use analyst mean target when it's above the entry zone, else None
        target = None
        if analyst_target and analyst_target > entry_high:
            target = round(float(analyst_target), 2)

        return {
            "screen": screen,
            "entry_low": entry_low,
            "entry_high": entry_high,
            "stop": stop,
            "target": target,
        }
    except Exception as e:
        print(f"fetch_levels failed for {ticker}: {e}")
        return None

# helper alias (avoids importing pandas at module level just for concat)
def pandas_concat(frames, axis=1):
    import pandas as pd
    return pd.concat(frames, axis=axis)

# ── Price fetch ───────────────────────────────────────────────────────────────────────

def get_prices():
    tickers = list(STRIKES.keys())
    data = yf.download(tickers, period="2d", auto_adjust=True, progress=False)
    prices = {}
    for t in tickers:
        try:
            prices[t] = round(float(data["Close"][t].dropna().iloc[-1]), 2)
        except Exception:
            prices[t] = None
    return prices

# ── Message builder ──────────────────────────────────────────────────────────────────

def build_note_section(prices, today):
    """Structured-note summary: terms, strike table, buy-event status."""
    drop = NOTE["trigger_drop"]
    up = NOTE["upside_pct"]
    cap_usd = NOTE["capital_usd"]
    days_left = (NOTE["maturity"] - today).days
    tickers = " \u00b7 ".join(STRIKES)

    lines = [
        f"<b>\U0001f4cc Structured note \u2014 matures {NOTE['maturity'].strftime('%d %b %Y')}"
        f" ({days_left} days left)</b>",
        f"SGD {NOTE['capital_sgd']:,} (USD {cap_usd:,}) on {tickers}",
        f"<i>At maturity, only the worst of the {len(STRIKES)} stocks (vs its strike) matters:</i>",
        f"  \u2022 Below \u2212{drop:.0%} \u2192 the note buys that stock at its \u2212{drop:.0%} price",
        f"  \u2022 \u2212{drop:.0%} to +{up:.1%} \u2192 fixed +{up:.1%} payout",
        f"  \u2022 Above +{up:.1%} \u2192 payout = the worst stock's gain",
        "",
    ]

    # Strike table (monospace so columns line up in Telegram)
    trig_hdr = "\u2212" + f"{drop:.0%}"
    rows = [f"{'':<5}{'Strike':>7}{trig_hdr:>8}{'Last':>8}{'vs strike':>10}"]
    pct = {}
    for t, strike in STRIKES.items():
        price = prices.get(t)
        trig = strike * (1 - drop)
        if price is None:
            rows.append(f"{t:<5}{strike:>7.2f}{trig:>8.2f}{'n/a':>8}{'n/a':>10}")
            continue
        p = (price / strike - 1) * 100
        pct[t] = p
        rows.append(f"{t:<5}{strike:>7.2f}{trig:>8.2f}{price:>8.2f}{p:>+9.2f}%")
    lines.append("<pre>" + html.escape("\n".join(rows)) + "</pre>")

    if not pct:
        lines.append("\u26aa Prices unavailable \u2014 buy-event status unknown.")
        return lines, pct

    worst = min(pct, key=pct.get)
    w_pct = pct[worst]
    w_price = prices[worst]
    w_trig = STRIKES[worst] * (1 - drop)
    shares = cap_usd / w_trig
    pnl = shares * (w_price - w_trig)
    pnl_pct = (w_price / w_trig - 1) * 100
    room = (1 - w_trig / w_price) * 100  # % fall from today before trigger

    lines.append("")
    if w_price < w_trig:
        lines.append("\U0001f534 <b>Buy event if this holds at maturity</b>")
        lines.append(
            f"Worst performer: <b>{worst}</b> {w_pct:+.2f}% vs strike "
            f"(below the \u2212{drop:.0%} line at ${w_trig:.2f})"
        )
        lines.append(f"\u2192 Buy <b>{shares:,.0f} {worst}</b> shares @ ${w_trig:.2f} (USD {cap_usd:,})")
        lines.append(f"\u2192 Paper loss at today's ${w_price:.2f}: <b>\u2212USD {abs(pnl):,.0f}</b> ({pnl_pct:+.2f}%)")
    else:
        payout_pct = max(up * 100, w_pct)
        payout = cap_usd * payout_pct / 100
        if w_pct >= up * 100:
            lines.append(f"\U0001f680 <b>Payout {payout_pct:.2f}% if this holds at maturity</b>")
            lines.append(f"Worst performer: <b>{worst}</b> {w_pct:+.2f}% vs strike (above +{up:.1%})")
        else:
            near = room <= NOTE["near_pct"]
            icon = "\U0001f7e1" if near else "\U0001f7e2"
            note = " \u2014 close to the buy trigger" if near else ""
            lines.append(f"{icon} <b>Payout +{up:.1%} if this holds at maturity</b>{note}")
            lines.append(f"Worst performer: <b>{worst}</b> {w_pct:+.2f}% vs strike")
        lines.append(f"\u2192 Payout: <b>+USD {payout:,.0f}</b> on USD {cap_usd:,}")
        lines.append(
            f"\u2192 {worst} can fall another <b>{room:.2f}%</b> (to ${w_trig:.2f}) "
            f"before it becomes a buy event of {shares:,.0f} shares"
        )

    return lines, pct


def build_message(prices, earnings_map, levels_map, date_str, today=None):
    today = today or datetime.date.today()
    lines = [f"<b>\U0001f4ca Daily Stock Watch \u2014 {date_str}</b>", ""]
    note_lines, pct = build_note_section(prices, today)
    lines.extend(note_lines)

    # Upcoming earnings summary (sorted by proximity)
    upcoming = sorted(
        [(t, e) for t, e in earnings_map.items() if e.get("days") is not None],
        key=lambda x: x[1]["days"],
    )
    if upcoming:
        lines.append("")
        lines.append("<b>\U0001f4c5 Upcoming earnings</b>")
        for ticker, e in upcoming:
            days = e["days"]
            label = e["date"].strftime("%b %d")
            if days <= 0:
                tag = " \u26a0\ufe0f reporting now/just reported"
            elif days <= 7:
                tag = f" \u26a0\ufe0f <b>this week</b>"
            elif days <= 14:
                tag = " \u23f0 next 2 weeks"
            else:
                tag = ""
            rec = (e["recommendation"] or "").replace("_", " ").title()
            target = f" | PT ${e['target']:.0f}" if e["target"] else ""
            eps = f" | EPS est ${e['eps_est']:.2f}" if e["eps_est"] is not None else ""
            lines.append(f"  {ticker}: {label} ({days:+d}d){tag}  {rec}{target}{eps}")

    lines.append("")
    lines.append("<b>\U0001f50e Per stock</b>")
    for ticker, strike in STRIKES.items():
        lines.append("")
        up = strike * (1 + NOTE["upside_pct"])
        lines.append(f"<b>{ticker}</b>  +{NOTE['upside_pct']:.1%} level: ${up:.2f}")
        e = earnings_map.get(ticker, {})
        if e.get("days") is not None:
            lines.append(f"\U0001f4c5 Earnings {e['date'].strftime('%b %d')} ({e['days']:+d}d)")
        lv = levels_map.get(ticker)
        if lv:
            screen_label = lv["screen"].replace("_", " ").title()
            lines.append(
                f"\U0001f3af Entry: ${lv['entry_low']:.2f} \u2013 ${lv['entry_high']:.2f}"
                f"  |  Stop: ${lv['stop']:.2f}"
                + (f"  |  PT: ${lv['target']:.2f}" if lv.get("target") else "")
                + f"  <i>({screen_label})</i>"
            )

    return "\n".join(lines)

# ── Telegram post ────────────────────────────────────────────────────────────────────

def post(text):
    resp = requests.post(
        f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
        data={"chat_id": CHAT_ID, "parse_mode": "HTML", "text": text},
        timeout=15,
    )
    return resp.json()


def split_message(text, limit=4000):
    """Split on blank lines so each chunk fits Telegram's 4096-char limit."""
    chunks, cur = [], ""
    for block in text.split("\n\n"):
        candidate = f"{cur}\n\n{block}" if cur else block
        if len(candidate) <= limit:
            cur = candidate
        else:
            if cur:
                chunks.append(cur)
            cur = block
    if cur:
        chunks.append(cur)
    return chunks

# ── Main ──────────────────────────────────────────────────────────────────────────────

def main():
    sgt = pytz.timezone("Asia/Singapore")
    now_sgt = datetime.datetime.now(sgt)
    date_str = now_sgt.strftime("%Y-%m-%d")

    prices = get_prices()
    earnings_map = {}
    for ticker in STRIKES:
        try:
            earnings_map[ticker] = fetch_earnings_data(ticker)
        except Exception as e:
            print(f"earnings fetch failed for {ticker}: {e}")
            earnings_map[ticker] = {}

    levels_map = {}
    for ticker in STRIKES:
        try:
            analyst_target = (earnings_map.get(ticker) or {}).get("target")
            levels_map[ticker] = fetch_levels(ticker, analyst_target)
        except Exception as e:
            print(f"levels fetch failed for {ticker}: {e}")
            levels_map[ticker] = None

    msg = build_message(prices, earnings_map, levels_map, date_str, now_sgt.date())

    for i, chunk in enumerate(split_message(msg), 1):
        result = post(chunk)
        if result.get("ok"):
            print(f"Posted part {i} successfully.")
            continue
        print(f"Part {i} first attempt failed: {result}")
        time.sleep(5)
        result2 = post(chunk)
        if result2.get("ok"):
            print(f"Posted part {i} on retry.")
        else:
            print(f"Part {i} retry failed: {result2}")
            sys.exit(1)

if __name__ == "__main__":
    main()
