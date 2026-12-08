"""Pydantic v2 response schemas with NaN/Inf sanitization for the API."""

from __future__ import annotations

import datetime as dt
import math
from typing import Annotated, Any

from pydantic import BaseModel, BeforeValidator


def _sanitize_float(value: Any) -> float | None:
    """Convert non-finite numeric values (NaN, +Inf, -Inf) to None for valid JSON."""
    if value is None:
        return None
    num = float(value)
    return num if math.isfinite(num) else None


def _to_iso_date(value: Any) -> str | None:
    """Normalize date/datetime objects to ISO-8601 `YYYY-MM-DD` strings."""
    if value is None:
        return None
    if isinstance(value, dt.datetime):
        return value.date().isoformat()
    if isinstance(value, dt.date):
        return value.isoformat()
    return str(value)


FiniteFloat = Annotated[float | None, BeforeValidator(_sanitize_float)]
ISODateStr = Annotated[str, BeforeValidator(_to_iso_date)]
OptionalISODateStr = Annotated[str | None, BeforeValidator(_to_iso_date)]


class HealthResponse(BaseModel):
    """Warehouse health and dataset freshness summary."""

    status: str
    latest_trade_date: OptionalISODateStr
    total_stocks: int


class ScreenerItem(BaseModel):
    """Single stock snapshot returned by the screener endpoint."""

    symbol: str
    company_name: str | None = None
    sector: str | None = None
    trade_date: ISODateStr
    price: FiniteFloat = None
    market_cap: FiniteFloat = None
    price_change_1d_pct: FiniteFloat = None
    price_change_5d_pct: FiniteFloat = None
    price_change_1m_pct: FiniteFloat = None
    price_change_3m_pct: FiniteFloat = None
    avg_vol_20d: FiniteFloat = None
    vol_change_20d_pct: FiniteFloat = None


class ScreenerResponse(BaseModel):
    """Paginated screener response payload."""

    total: int
    limit: int
    offset: int
    items: list[ScreenerItem]


class OHLCVBar(BaseModel):
    """Single daily OHLCV bar formatted for TradingView `lightweight-charts`."""

    time: ISODateStr
    open: FiniteFloat = None
    high: FiniteFloat = None
    low: FiniteFloat = None
    close: FiniteFloat = None
    volume: FiniteFloat = None


class StockOHLCVResponse(BaseModel):
    """Ticker metadata paired with ascending chronological OHLCV bars."""

    symbol: str
    company_name: str | None = None
    sector: str | None = None
    market_cap: FiniteFloat = None
    bars: list[OHLCVBar]
