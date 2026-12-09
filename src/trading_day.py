"""China commodity trading-day identity for DCE rollover.

The clock fallback is Asia/Shanghai. A weekday before 21:00 keeps that
calendar date, including the 15:00-21:00 break. At 21:00 the night session
belongs to the next weekday, so Friday 21:00 is Monday.

This is not the old save-time rule that rolled today into yesterday between
15:00 and 18:00. CTP's reported trading day overrides the clock when present.
Holidays are not embedded; set DCE_TRADING_DAY or trust the CTP day.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

SHANGHAI = ZoneInfo("Asia/Shanghai")
NIGHT_SESSION_START_HOUR = 21


class TradingDayError(ValueError):
    """Trading day is not YYYYMMDD, or it moves backwards."""


def normalize_trading_day(value: str) -> str:
    text = str(value).strip()
    if len(text) != 8 or not text.isdigit():
        raise TradingDayError(f"trading day must be YYYYMMDD, got {value!r}")
    year, month, day = int(text[0:4]), int(text[4:6]), int(text[6:8])
    try:
        date(year, month, day)
    except ValueError as exc:
        raise TradingDayError(f"trading day is not a real date: {value!r}") from exc
    return text


def _next_weekday(day: date) -> date:
    nxt = day + timedelta(days=1)
    while nxt.weekday() >= 5:
        nxt += timedelta(days=1)
    return nxt


def resolve_trading_day(now: datetime) -> str:
    """Return YYYYMMDD for an aware timestamp."""

    if now.tzinfo is None:
        raise TradingDayError("trading-day clock requires a timezone-aware timestamp")
    local = now.astimezone(SHANGHAI)
    day = local.date()
    weekday = day.weekday()
    if weekday == 5:
        resolved = _next_weekday(day - timedelta(days=1))
    elif weekday == 6:
        resolved = day + timedelta(days=1)
    elif local.hour >= NIGHT_SESSION_START_HOUR:
        resolved = _next_weekday(day)
    else:
        resolved = day
    return resolved.strftime("%Y%m%d")


def current_trading_day(now: datetime | None = None, override: str | None = None) -> str:
    if override is not None and str(override).strip():
        return normalize_trading_day(override)
    if now is None:
        now = datetime.now(SHANGHAI)
    return resolve_trading_day(now)
