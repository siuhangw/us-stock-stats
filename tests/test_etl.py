"""Unit and integration tests for the Sprint 1 Stooq ETL pipeline."""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

import duckdb
import httpx
import polars as pl
import pytest

from etl.fetch_metadata import (
    fetch_and_cache_metadata,
    normalize_nasdaq_payload,
    normalize_sec_payload,
    write_metadata_to_duckdb,
)
from etl.ingest_stooq import (
    build_screener_latest,
    compute_screener_metrics,
    parse_stooq_stream,
    run_ingestion,
)

HEADER = "<TICKER>,<PER>,<DATE>,<TIME>,<OPEN>,<HIGH>,<LOW>,<CLOSE>,<VOL>,<OPENINT>"


def _make_stooq_csv(
    ticker: str,
    rows: list[tuple[str, float, float, float, float, float]],
) -> bytes:
    """Build Stooq-format CSV bytes from `(YYYYMMDD, open, high, low, close, vol)` rows."""
    lines = [HEADER]
    for date_str, o, h, l, c, v in rows:
        lines.append(f"{ticker},D,{date_str},000000,{o},{h},{l},{c},{v},0")
    return ("\n".join(lines) + "\n").encode("utf-8")


def test_parse_stooq_stream_normalizes_ticker_and_filters_trailing_12m() -> None:
    """Verify .US stripping, uppercasing, YYYYMMDD parsing, and >= max_date - 365d filter."""
    csv_a = _make_stooq_csv(
        "aapl.us",
        [
            ("20251206", 100, 101, 99, 100.0, 1000.0),  # 366 days before 20261207 -> dropped
            ("20251207", 101, 102, 100, 101.0, 1100.0),  # exactly 365 days -> kept
            ("20261207", 200, 205, 198, 202.0, 1500.5),  # fractional vol -> kept
        ],
    )
    csv_b = _make_stooq_csv(
        "msft.us",
        [
            ("20261204", 300, 305, 299, 302.0, 2000.0),
        ],
    )

    df = parse_stooq_stream([csv_a, csv_b, b""])
    assert set(df["symbol"].to_list()) == {"AAPL", "MSFT"}

    aapl = df.filter(pl.col("symbol") == "AAPL").sort("trade_date")
    assert aapl["trade_date"].to_list() == [dt.date(2025, 12, 7), dt.date(2026, 12, 7)]
    assert aapl["volume"].to_list() == [1100.0, 1500.5]


def test_compute_screener_metrics_exact_math_and_partition_isolation() -> None:
    """Verify exact 1D/5D/1M/3M price % change and 20D SMA volume % change math."""
    start = dt.date(2026, 1, 1)
    # 70 sequential trading days for TESTA with deterministic close & volume
    # Day 0..69: close = 100 + i, volume = 1000 (except day 69 volume = 1500)
    rows_a = []
    for i in range(70):
        d = start + dt.timedelta(days=i)
        close = 100.0 + i
        vol = 1500.0 if i == 69 else 1000.0
        rows_a.append(
            {
                "symbol": "TESTA",
                "trade_date": d,
                "open": close,
                "high": close,
                "low": close,
                "close": close,
                "volume": vol,
            }
        )

    # Second symbol TESTB with only 2 days to verify partition isolation & null handling
    rows_b = [
        {
            "symbol": "TESTB",
            "trade_date": start,
            "open": 50.0,
            "high": 50.0,
            "low": 50.0,
            "close": 50.0,
            "volume": 500.0,
        },
        {
            "symbol": "TESTB",
            "trade_date": start + dt.timedelta(days=1),
            "open": 55.0,
            "high": 55.0,
            "low": 55.0,
            "close": 55.0,
            "volume": 600.0,
        },
    ]

    bars_df = pl.DataFrame(rows_a + rows_b)
    metrics = compute_screener_metrics(bars_df)

    last_a = metrics.filter(
        (pl.col("symbol") == "TESTA") & (pl.col("trade_date") == start + dt.timedelta(days=69))
    ).row(0, named=True)

    # At i = 69, close = 169.0
    assert last_a["price_change_1d_pct"] == pytest.approx((169.0 - 168.0) / 168.0 * 100.0)
    assert last_a["price_change_5d_pct"] == pytest.approx((169.0 - 164.0) / 164.0 * 100.0)
    assert last_a["price_change_1m_pct"] == pytest.approx((169.0 - 148.0) / 148.0 * 100.0)
    assert last_a["price_change_3m_pct"] == pytest.approx((169.0 - 106.0) / 106.0 * 100.0)

    # Last 20 volumes: 19 days of 1000.0 + 1 day of 1500.0 => avg = 1025.0
    expected_avg_vol = (19 * 1000.0 + 1500.0) / 20.0
    expected_vol_pct = (1500.0 - expected_avg_vol) / expected_avg_vol * 100.0
    assert last_a["avg_vol_20d"] == pytest.approx(expected_avg_vol)
    assert last_a["vol_change_20d_pct"] == pytest.approx(expected_vol_pct)

    # Verify TESTB day 1 has 1D change of +10% and None for longer windows / 20d SMA
    last_b = metrics.filter(
        (pl.col("symbol") == "TESTB") & (pl.col("trade_date") == start + dt.timedelta(days=1))
    ).row(0, named=True)
    assert last_b["price_change_1d_pct"] == pytest.approx(10.0)
    assert last_b["price_change_5d_pct"] is None
    assert last_b["price_change_1m_pct"] is None
    assert last_b["price_change_3m_pct"] is None
    assert last_b["avg_vol_20d"] is None
    assert last_b["vol_change_20d_pct"] is None


def test_compute_screener_metrics_handles_zero_denominators() -> None:
    """Zero prior close or zero 20D avg volume should produce None rather than inf/NaN."""
    start = dt.date(2026, 1, 1)
    rows = [
        {
            "symbol": "ZERO",
            "trade_date": start + dt.timedelta(days=i),
            "open": 0.0,
            "high": 0.0,
            "low": 0.0,
            "close": 0.0 if i == 0 else 10.0,
            "volume": 0.0,
        }
        for i in range(21)
    ]
    metrics = compute_screener_metrics(pl.DataFrame(rows))
    row_1 = metrics.filter(pl.col("trade_date") == start + dt.timedelta(days=1)).row(0, named=True)
    row_20 = metrics.filter(pl.col("trade_date") == start + dt.timedelta(days=20)).row(0, named=True)
    assert row_1["price_change_1d_pct"] is None
    assert row_20["avg_vol_20d"] == 0.0
    assert row_20["vol_change_20d_pct"] is None


def test_build_screener_latest_computes_market_cap() -> None:
    """Verify market_cap = close * shares_outstanding and null-safe left join."""
    metrics = pl.DataFrame(
        [
            {
                "symbol": "AAPL",
                "trade_date": dt.date(2026, 12, 7),
                "open": 240.0,
                "high": 242.0,
                "low": 239.0,
                "close": 241.5,
                "volume": 50_000_000.0,
                "price_change_1d_pct": 1.2,
                "price_change_5d_pct": 2.5,
                "price_change_1m_pct": 5.0,
                "price_change_3m_pct": 12.0,
                "avg_vol_20d": 48_000_000.0,
                "vol_change_20d_pct": 4.1666667,
            },
            {
                "symbol": "NOMETA",
                "trade_date": dt.date(2026, 12, 7),
                "open": 10.0,
                "high": 10.5,
                "low": 9.8,
                "close": 10.2,
                "volume": 1000.0,
                "price_change_1d_pct": None,
                "price_change_5d_pct": None,
                "price_change_1m_pct": None,
                "price_change_3m_pct": None,
                "avg_vol_20d": None,
                "vol_change_20d_pct": None,
            },
        ]
    )
    metadata = pl.DataFrame(
        [
            {
                "symbol": "AAPL",
                "company_name": "Apple Inc.",
                "sector": "Technology",
                "shares_outstanding": 15_000_000_000.0,
            }
        ]
    )

    latest = build_screener_latest(metrics, metadata)
    aapl = latest.filter(pl.col("symbol") == "AAPL").row(0, named=True)
    nometa = latest.filter(pl.col("symbol") == "NOMETA").row(0, named=True)

    assert aapl["market_cap"] == pytest.approx(241.5 * 15_000_000_000.0)
    assert aapl["company_name"] == "Apple Inc."
    assert nometa["market_cap"] is None
    assert nometa["company_name"] is None


def test_metadata_normalization_and_sec_fallback_with_cache(tmp_path: Path) -> None:
    """Verify NASDAQ normalization, SEC fallback on HTTP failure, and Parquet caching."""
    nasdaq_df = normalize_nasdaq_payload(
        {
            "data": {
                "rows": [
                    {
                        "symbol": "brk/b",
                        "name": "Berkshire Hathaway Inc.",
                        "lastsale": "$450.00",
                        "marketCap": "900,000,000,000",
                        "sector": "Finance",
                    }
                ]
            }
        }
    )
    assert nasdaq_df.row(0, named=True) == {
        "symbol": "BRK-B",
        "company_name": "Berkshire Hathaway Inc.",
        "sector": "Finance",
        "shares_outstanding": pytest.approx(2_000_000_000.0),
    }

    sec_df = normalize_sec_payload(
        {"0": {"cik_str": 320193, "ticker": "aapl", "title": "Apple Inc."}}
    )
    assert sec_df.row(0, named=True) == {
        "symbol": "AAPL",
        "company_name": "Apple Inc.",
        "sector": None,
        "shares_outstanding": None,
    }

    calls: list[str] = []

    def mock_handler(request: httpx.Request) -> httpx.Response:
        calls.append(str(request.url))
        if "nasdaq.com" in str(request.url):
            return httpx.Response(503, text="Service Unavailable")
        return httpx.Response(
            200,
            json={"0": {"cik_str": 1045810, "ticker": "NVDA", "title": "NVIDIA CORP"}},
        )

    cache_path = tmp_path / "metadata_cache.parquet"
    with httpx.Client(transport=httpx.MockTransport(mock_handler)) as client:
        df1 = fetch_and_cache_metadata(cache_path=cache_path, client=client)
        assert len(calls) == 2
        assert cache_path.exists()
        assert df1["symbol"].to_list() == ["NVDA"]

        # Second call should read from Parquet cache with zero network requests
        df2 = fetch_and_cache_metadata(cache_path=cache_path, client=client)
        assert len(calls) == 2
        assert df2["symbol"].to_list() == ["NVDA"]

    db_path = tmp_path / "meta.duckdb"
    count = write_metadata_to_duckdb(df2, db_path=db_path)
    assert count == 1


def test_sample_ingestion_end_to_end(tmp_path: Path) -> None:
    """Verify --sample ingestion creates expected DuckDB schemas, rows, and metrics."""
    db_path = tmp_path / "sample_stocks.duckdb"
    counts = run_ingestion(sample=True, db_path=db_path)

    assert counts["stock_metadata"] == 5
    assert counts["screener_latest"] == 5
    assert counts["daily_bars"] > 1000

    sample_meta = {
        row["symbol"]: row
        for row in json.loads(Path("tests/fixtures/metadata_sample.json").read_text(encoding="utf-8"))
    }

    conn = duckdb.connect(str(db_path), read_only=True)
    try:
        tables = {row[0] for row in conn.execute("SHOW TABLES").fetchall()}
        assert tables == {"daily_bars", "stock_metadata", "screener_latest"}

        bars_cols = [row[0] for row in conn.execute("DESCRIBE daily_bars").fetchall()]
        assert bars_cols == ["symbol", "trade_date", "open", "high", "low", "close", "volume"]

        meta_cols = [row[0] for row in conn.execute("DESCRIBE stock_metadata").fetchall()]
        assert meta_cols == ["symbol", "company_name", "sector", "shares_outstanding"]

        screener_cols = [row[0] for row in conn.execute("DESCRIBE screener_latest").fetchall()]
        assert screener_cols == [
            "symbol",
            "trade_date",
            "company_name",
            "sector",
            "close",
            "volume",
            "shares_outstanding",
            "market_cap",
            "price_change_1d_pct",
            "price_change_5d_pct",
            "price_change_1m_pct",
            "price_change_3m_pct",
            "avg_vol_20d",
            "vol_change_20d_pct",
        ]

        date_span = conn.execute(
            "SELECT MIN(trade_date), MAX(trade_date) FROM daily_bars"
        ).fetchone()
        assert (date_span[1] - date_span[0]).days <= 365

        rows = conn.execute(
            "SELECT symbol, close, shares_outstanding, market_cap, price_change_1d_pct, "
            "price_change_3m_pct, vol_change_20d_pct FROM screener_latest ORDER BY symbol"
        ).fetchall()
        assert [r[0] for r in rows] == ["AAPL", "AMD", "MSFT", "NVDA", "TSLA"]
        for sym, close, shares, mcap, chg1d, chg3m, vol_chg in rows:
            assert shares == pytest.approx(sample_meta[sym]["shares_outstanding"])
            assert mcap == pytest.approx(close * shares)
            assert chg1d is not None
            assert chg3m is not None
            assert vol_chg is not None
    finally:
        conn.close()
