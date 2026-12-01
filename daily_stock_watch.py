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

# ── Price fetch ───────────────────────────────────────────────────────────────────────

def get_prices():
    tickers = list(STRIKES.keys())
    prices = {t: None for t in tickers}
    # threads=False: parallel downloads share yfinance's SQLite cache and can
    # fail with "database is locked".
    try:
        data = yf.download(tickers, period="5d", auto_adjust=True, progress=False, threads=False)
        for t in tickers:
            try:
                prices[t] = round(float(data["Close"][t].dropna().iloc[-1]), 2)
            except Exception:
                pass
    except Exception as e:
        print(f"batch price download failed: {e}")

    # Retry any ticker that still has no price, one at a time, backing off
    # (5s, 10s, 20s, 40s, 60s ≈ 2 min worst case)
    for t in tickers:
        for attempt, wait in enumerate([5, 10, 20, 40, 60], 1):
            if prices[t] is not None:
                break
            try:
                close = yf.Ticker(t).history(period="5d", auto_adjust=True)["Close"].dropna()
                prices[t] = round(float(close.iloc[-1]), 2)
                print(f"price for {t} fetched on retry {attempt}")
            except Exception as e:
                print(f"price retry {attempt} failed for {t}: {e}")
                time.sleep(wait)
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

    status = []  # outcome-at-maturity lines, shown at the bottom of the message
    if not pct:
        status.append("\u26aa Prices unavailable \u2014 buy-event status unknown.")
        return lines, status, pct

    missing = [t for t in STRIKES if t not in pct]
    if missing:
        status.append(
            f"⚠️ <b>No price for {', '.join(missing)}</b> — the outcome below "
            f"ignores {'it' if len(missing) == 1 else 'them'} and may be wrong."
        )

    worst = min(pct, key=pct.get)
    w_pct = pct[worst]
    w_price = prices[worst]
    w_trig = STRIKES[worst] * (1 - drop)
    shares = cap_usd / w_trig
    pnl = shares * (w_price - w_trig)
    pnl_pct = (w_price / w_trig - 1) * 100
    room = (1 - w_trig / w_price) * 100  # % fall from today before trigger

    if w_price < w_trig:
        status.append("\U0001f534 <b>Buy event if this holds at maturity</b>")
        status.append(
            f"Worst performer: <b>{worst}</b> {w_pct:+.2f}% vs strike "
            f"(below the \u2212{drop:.0%} line at ${w_trig:.2f})"
        )
        status.append(f"\u2192 Buy <b>{shares:,.0f} {worst}</b> shares @ ${w_trig:.2f} (USD {cap_usd:,})")
        status.append(f"\u2192 Paper loss at today's ${w_price:.2f}: <b>\u2212USD {abs(pnl):,.0f}</b> ({pnl_pct:+.2f}%)")
    else:
        payout_pct = max(up * 100, w_pct)
        payout = cap_usd * payout_pct / 100
        if w_pct >= up * 100:
            w_up = STRIKES[worst] * (1 + up)
            cushion = (1 - w_up / w_price) * 100
            status.append(f"\U0001f680 <b>Payout {payout_pct:.2f}% if this holds at maturity</b>")
            status.append(f"Worst performer: <b>{worst}</b> {w_pct:+.2f}% vs strike (above +{up:.1%})")
            status.append(f"\u2192 Payout: <b>+USD {payout:,.0f}</b> on USD {cap_usd:,}")
            status.append(
                f"\u2192 {worst} can fall another <b>{cushion:.2f}%</b> (to ${w_up:.2f}) "
                f"before the payout drops to the fixed +{up:.1%}"
            )
        else:
            near = room <= NOTE["near_pct"]
            icon = "\U0001f7e1" if near else "\U0001f7e2"
            note = " \u2014 close to the buy trigger" if near else ""
            status.append(f"{icon} <b>Payout +{up:.1%} if this holds at maturity</b>{note}")
            status.append(f"Worst performer: <b>{worst}</b> {w_pct:+.2f}% vs strike")
            status.append(f"\u2192 Payout: <b>+USD {payout:,.0f}</b> on USD {cap_usd:,}")
            status.append(
                f"\u2192 {worst} can fall another <b>{room:.2f}%</b> (to ${w_trig:.2f}) "
                f"before it becomes a buy event of {shares:,.0f} shares"
            )

    return lines, status, pct


def build_message(prices, earnings_map, date_str, today=None):
    today = today or datetime.date.today()
    lines = [f"<b>\U0001f4ca Daily Stock Watch \u2014 {date_str}</b>", ""]
    note_lines, status_lines, pct = build_note_section(prices, today)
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
    lines.append("<b>\U0001f4cf Distance to the key prices</b>")
    drop, up = NOTE["trigger_drop"], NOTE["upside_pct"]
    for ticker, strike in STRIKES.items():
        price = prices.get(ticker)
        trig = strike * (1 - drop)
        up_px = strike * (1 + up)
        lines.append("")
        if price is None:
            lines.append(f"<b>{ticker}</b>  price unavailable")
            continue
        lines.append(f"<b>{ticker}</b>  ${price:.2f}")
        if price < trig:
            gap = (1 - price / trig) * 100
            lines.append(f"  \U0001f534 {gap:.1f}% below \u2212{drop:.0%} (${trig:.2f})")
        else:
            gap = (1 - trig / price) * 100
            icon = "\U0001f7e1" if gap <= NOTE["near_pct"] else "\U0001f7e2"
            lines.append(f"  {icon} {gap:.1f}% above \u2212{drop:.0%} (${trig:.2f})")
        if price < up_px:
            need = (up_px / price - 1) * 100
            lines.append(f"  \U0001f3af needs +{need:.1f}% to reach +{up:.1%} (${up_px:.2f})")
        else:
            over = (1 - up_px / price) * 100
            lines.append(f"  \U0001f680 {over:.1f}% above +{up:.1%} (${up_px:.2f})")

    # Outcome at maturity goes last
    lines.append("")
    lines.append("<b>\U0001f3c1 At maturity</b>")
    lines.extend(status_lines)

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

    # The outcome depends on the worst of ALL stocks, so never send a report
    # with a missing price. Exit code 2 tells the workflow to retry later;
    # only the workflow's final attempt (FINAL_ATTEMPT=1) sends an alert.
    missing = [t for t, p in prices.items() if p is None]
    if missing:
        print(f"Missing prices for {missing}; report not sent.")
        if os.environ.get("FINAL_ATTEMPT") == "1":
            post(
                f"<b>⚠️ Daily Stock Watch — {date_str}: not sent</b>\n"
                f"Couldn't get a price for {', '.join(missing)} after retrying for about "
                f"30 minutes, so the payout / buy-event status would be inaccurate. "
                f"Re-run the workflow later, or wait for the next scheduled run."
            )
        sys.exit(2)

    earnings_map = {}
    for ticker in STRIKES:
        try:
            earnings_map[ticker] = fetch_earnings_data(ticker)
        except Exception as e:
            print(f"earnings fetch failed for {ticker}: {e}")
            earnings_map[ticker] = {}

    msg = build_message(prices, earnings_map, date_str, now_sgt.date())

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
