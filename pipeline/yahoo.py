"""Yahoo Finance chart endpoint — SPY's dividend history, and SPY's daily bars as a fallback.

Nasdaq's dividend endpoint covers Nasdaq-listed securities only (SPY trades on NYSE Arca), which the
first live run showed on 2026-10-20. Unofficial endpoint, one call a day.
"""
from __future__ import annotations

import datetime as dt
from zoneinfo import ZoneInfo

import pandas as pd

HOSTS = ("https://query1.finance.yahoo.com", "https://query2.finance.yahoo.com")
NY = ZoneInfo("America/New_York")


def parse_dividends(payload: dict, symbol: str) -> pd.DataFrame:
    result = ((payload.get("chart") or {}).get("result") or [None])[0] or {}
    divs = ((result.get("events") or {}).get("dividends") or {}).values()
    rows = [{"symbol": symbol,
             "ex_date": dt.datetime.fromtimestamp(int(d["date"]), tz=NY).date(),
             "amount": float(d["amount"])} for d in divs if d.get("date") and d.get("amount") is not None]
    df = pd.DataFrame(rows, columns=["symbol", "ex_date", "amount"])
    return df.sort_values("ex_date").reset_index(drop=True)


def dividends(session, symbol: str = "SPY") -> pd.DataFrame:
    last = None
    for host in HOSTS:
        try:
            r = session.get(f"{host}/v8/finance/chart/{symbol}",
                            params={"range": "max", "interval": "1mo", "events": "div"}, timeout=60)
            r.raise_for_status()
            return parse_dividends(r.json(), symbol)
        except Exception as exc:  # noqa: BLE001 - try the other host
            last = exc
    raise RuntimeError(f"Yahoo dividends failed on both hosts: {last}")


def parse_daily(payload: dict, symbol: str, now: dt.datetime | None = None) -> pd.DataFrame:
    """Daily OHLCV bars, dated in New York. Drops bars with no close, and today's bar before 16:30 New York
    time, because Yahoo's bar for a session still trading carries the current price as its close."""
    cols = ["symbol", "date", "open", "high", "low", "close", "volume"]
    result = ((payload.get("chart") or {}).get("result") or [None])[0] or {}
    q = (((result.get("indicators") or {}).get("quote")) or [{}])[0]
    now = (now or dt.datetime.now(tz=NY)).astimezone(NY)
    rows = []
    for i, t in enumerate(result.get("timestamp") or []):
        bar = {k: (q.get(k) or [None] * (i + 1))[i] for k in ("open", "high", "low", "close", "volume")}
        if any(bar[k] is None for k in ("open", "high", "low", "close")):
            continue
        day = dt.datetime.fromtimestamp(int(t), tz=NY).date()
        if day == now.date() and (now.hour, now.minute) < (16, 30):
            continue
        rows.append({"symbol": symbol, "date": day, **{k: float(bar[k] or 0) for k in bar}})
    return pd.DataFrame(rows, columns=cols).sort_values("date").reset_index(drop=True)


def daily(session, symbol: str = "SPY", range_: str = "3mo") -> pd.DataFrame:
    last = None
    for host in HOSTS:
        try:
            r = session.get(f"{host}/v8/finance/chart/{symbol}",
                            params={"range": range_, "interval": "1d"}, timeout=60)
            r.raise_for_status()
            return parse_daily(r.json(), symbol)
        except Exception as exc:  # noqa: BLE001 - try the other host
            last = exc
    raise RuntimeError(f"Yahoo daily bars failed on both hosts: {last}")
