"""FastAPI application serving stock screener and OHLCV chart endpoints."""

from __future__ import annotations

import datetime as dt
from typing import Any, Literal

import duckdb
from fastapi import Depends, FastAPI, HTTPException, Query, status
from fastapi.middleware.cors import CORSMiddleware

from backend.db import get_db
from backend.schemas import (
    HealthResponse,
    OHLCVBar,
    ScreenerItem,
    ScreenerResponse,
    StockOHLCVResponse,
)

ALLOWED_ORIGINS = [
    "http://localhost:5173",
    "http://127.0.0.1:5173",
]

ALLOWED_SORT_COLUMNS: dict[str, str] = {
    "symbol": "symbol",
    "company_name": "company_name",
    "sector": "sector",
    "trade_date": "trade_date",
    "price": "close",
    "market_cap": "market_cap",
    "price_change_1d_pct": "price_change_1d_pct",
    "price_change_5d_pct": "price_change_5d_pct",
    "price_change_1m_pct": "price_change_1m_pct",
    "price_change_3m_pct": "price_change_3m_pct",
    "avg_vol_20d": "avg_vol_20d",
    "vol_change_20d_pct": "vol_change_20d_pct",
}

SORT_DIRECTIONS: dict[str, str] = {
    "asc": "ASC",
    "desc": "DESC",
}

SCREENER_SELECT_SQL = """
    symbol,
    company_name,
    sector,
    trade_date,
    close AS price,
    market_cap,
    price_change_1d_pct,
    price_change_5d_pct,
    price_change_1m_pct,
    price_change_3m_pct,
    avg_vol_20d,
    vol_change_20d_pct
"""

app = FastAPI(
    title="US Stock Statistics API",
    version="0.1.0",
    description="Read-only DuckDB analytical API for US equities screening and OHLCV charts.",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=ALLOWED_ORIGINS,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


def _escape_like(term: str) -> str:
    """Escape SQL LIKE wildcards in user-provided search substrings."""
    return term.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _build_screener_where(
    *,
    range_specs: list[tuple[float | None, str, str]],
    search: str | None,
    sector: str | None,
) -> tuple[str, list[Any]]:
    """Build a parameterized WHERE clause and bind values for `/api/screener`."""
    clauses: list[str] = []
    params: list[Any] = []

    for value, column, operator in range_specs:
        if value is not None:
            clauses.append(f"{column} {operator} ?")
            params.append(value)

    if search is not None:
        cleaned = search.strip()
        if cleaned:
            pattern = f"%{_escape_like(cleaned.lower())}%"
            clauses.append(
                "(LOWER(symbol) LIKE ? ESCAPE '\\' "
                "OR LOWER(COALESCE(company_name, '')) LIKE ? ESCAPE '\\')"
            )
            params.extend([pattern, pattern])

    if sector is not None:
        cleaned_sector = sector.strip()
        if cleaned_sector:
            clauses.append("LOWER(COALESCE(sector, '')) = LOWER(?)")
            params.append(cleaned_sector)

    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    return where_sql, params


def _rows_to_dicts(
    description: list[Any] | None, rows: list[tuple[Any, ...]]
) -> list[dict[str, Any]]:
    """Convert DuckDB fetchall tuples into column-keyed dicts."""
    if not description or not rows:
        return []
    columns = [col[0] for col in description]
    return [dict(zip(columns, row)) for row in rows]


@app.get("/api/health", response_model=HealthResponse)
def health_check(db: duckdb.DuckDBPyConnection = Depends(get_db)) -> HealthResponse:
    """Return API status, latest trade date, and total screened stocks."""
    latest_date, total_stocks = db.execute(
        "SELECT MAX(trade_date), COUNT(*) FROM screener_latest"
    ).fetchone()
    return HealthResponse(
        status="ok",
        latest_trade_date=latest_date,
        total_stocks=int(total_stocks or 0),
    )


@app.get("/api/screener", response_model=ScreenerResponse)
def get_screener(
    min_market_cap: float | None = Query(default=None),
    max_market_cap: float | None = Query(default=None),
    min_price: float | None = Query(default=None),
    max_price: float | None = Query(default=None),
    min_price_change_1d: float | None = Query(default=None),
    max_price_change_1d: float | None = Query(default=None),
    min_price_change_5d: float | None = Query(default=None),
    max_price_change_5d: float | None = Query(default=None),
    min_price_change_1m: float | None = Query(default=None),
    max_price_change_1m: float | None = Query(default=None),
    min_price_change_3m: float | None = Query(default=None),
    max_price_change_3m: float | None = Query(default=None),
    min_vol_change_20d: float | None = Query(default=None),
    max_vol_change_20d: float | None = Query(default=None),
    search: str | None = Query(default=None),
    sector: str | None = Query(default=None),
    sort_by: str = Query(default="market_cap"),
    sort_order: Literal["asc", "desc"] = Query(default="desc"),
    limit: int = Query(default=50, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
    db: duckdb.DuckDBPyConnection = Depends(get_db),
) -> ScreenerResponse:
    """Query stocks with multi-factor range filters, search, safe sorting, and pagination."""
    sort_column = ALLOWED_SORT_COLUMNS.get(sort_by)
    if sort_column is None:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=(
                f"Invalid sort_by '{sort_by}'. "
                f"Allowed values: {', '.join(sorted(ALLOWED_SORT_COLUMNS))}"
            ),
        )
    direction_sql = SORT_DIRECTIONS[sort_order]

    range_specs = [
        (min_market_cap, "market_cap", ">="),
        (max_market_cap, "market_cap", "<="),
        (min_price, "close", ">="),
        (max_price, "close", "<="),
        (min_price_change_1d, "price_change_1d_pct", ">="),
        (max_price_change_1d, "price_change_1d_pct", "<="),
        (min_price_change_5d, "price_change_5d_pct", ">="),
        (max_price_change_5d, "price_change_5d_pct", "<="),
        (min_price_change_1m, "price_change_1m_pct", ">="),
        (max_price_change_1m, "price_change_1m_pct", "<="),
        (min_price_change_3m, "price_change_3m_pct", ">="),
        (max_price_change_3m, "price_change_3m_pct", "<="),
        (min_vol_change_20d, "vol_change_20d_pct", ">="),
        (max_vol_change_20d, "vol_change_20d_pct", "<="),
    ]
    where_sql, params = _build_screener_where(
        range_specs=range_specs,
        search=search,
        sector=sector,
    )

    total = int(
        db.execute(
            f"SELECT COUNT(*) FROM screener_latest {where_sql}",
            params,
        ).fetchone()[0]
    )

    cursor = db.execute(
        f"""
        SELECT {SCREENER_SELECT_SQL}
        FROM screener_latest
        {where_sql}
        ORDER BY {sort_column} {direction_sql} NULLS LAST, symbol ASC
        LIMIT ? OFFSET ?
        """,
        [*params, limit, offset],
    )
    items = [
        ScreenerItem(**row)
        for row in _rows_to_dicts(cursor.description, cursor.fetchall())
    ]

    return ScreenerResponse(
        total=total,
        limit=limit,
        offset=offset,
        items=items,
    )


@app.get("/api/stocks/{symbol}/ohlcv", response_model=StockOHLCVResponse)
def get_stock_ohlcv(
    symbol: str,
    days: int = Query(default=365, ge=1, le=3650),
    db: duckdb.DuckDBPyConnection = Depends(get_db),
) -> StockOHLCVResponse:
    """Return metadata and ascending OHLCV bars for a given ticker symbol."""
    norm_symbol = symbol.strip().upper()
    if not norm_symbol:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Ticker symbol cannot be empty.",
        )

    snapshot = db.execute(
        """
        SELECT symbol, company_name, sector, market_cap, trade_date
        FROM screener_latest
        WHERE symbol = ?
        """,
        [norm_symbol],
    ).fetchone()

    if snapshot is None:
        latest_bar_date = db.execute(
            "SELECT MAX(trade_date) FROM daily_bars WHERE symbol = ?",
            [norm_symbol],
        ).fetchone()[0]
        if latest_bar_date is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Ticker '{norm_symbol}' not found.",
            )
        meta_row = db.execute(
            """
            SELECT company_name, sector
            FROM stock_metadata
            WHERE symbol = ?
            """,
            [norm_symbol],
        ).fetchone()
        company_name = meta_row[0] if meta_row else None
        sector = meta_row[1] if meta_row else None
        market_cap = None
        latest_date = latest_bar_date
    else:
        _, company_name, sector, market_cap, latest_date = snapshot

    cutoff_date = latest_date - dt.timedelta(days=days)
    bar_cursor = db.execute(
        """
        SELECT trade_date AS time, open, high, low, close, volume
        FROM daily_bars
        WHERE symbol = ? AND trade_date >= ?
        ORDER BY trade_date ASC
        """,
        [norm_symbol, cutoff_date],
    )
    bars = [
        OHLCVBar(**row)
        for row in _rows_to_dicts(bar_cursor.description, bar_cursor.fetchall())
    ]

    if not bars:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"No OHLCV bars found for '{norm_symbol}'.",
        )

    return StockOHLCVResponse(
        symbol=norm_symbol,
        company_name=company_name,
        sector=sector,
        market_cap=market_cap,
        bars=bars,
    )
