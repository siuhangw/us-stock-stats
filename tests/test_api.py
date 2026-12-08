"""FastAPI backend endpoint tests using TestClient and sample DuckDB fixtures."""

from __future__ import annotations

import datetime as dt
from pathlib import Path

import duckdb
import pytest
from fastapi.testclient import TestClient

from backend.main import app
from etl.ingest_stooq import run_ingestion


@pytest.fixture(scope="module")
def sample_db_path(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Build a temporary DuckDB warehouse from the 5-ticker sample fixtures."""
    db_path = tmp_path_factory.mktemp("api_db") / "stocks.duckdb"
    run_ingestion(sample=True, db_path=db_path)
    return db_path


@pytest.fixture()
def client(sample_db_path: Path, monkeypatch: pytest.MonkeyPatch) -> TestClient:
    """Provide a FastAPI TestClient pointing at the temporary sample DuckDB."""
    monkeypatch.setenv("STOCKS_DB_PATH", str(sample_db_path))
    return TestClient(app)


def test_health_endpoint(client: TestClient) -> None:
    """Verify `/api/health` reports ok status, latest trade date, and stock count."""
    resp = client.get("/api/health")
    assert resp.status_code == 200
    payload = resp.json()
    assert payload == {
        "status": "ok",
        "latest_trade_date": "2026-12-07",
        "total_stocks": 5,
    }


def test_screener_default_sorting_and_schema(client: TestClient) -> None:
    """Verify `/api/screener` defaults to market_cap DESC with expected fields."""
    resp = client.get("/api/screener")
    assert resp.status_code == 200
    data = resp.json()
    assert data["total"] == 5
    assert data["limit"] == 50
    assert data["offset"] == 0
    assert len(data["items"]) == 5

    mcaps = [item["market_cap"] for item in data["items"]]
    assert mcaps == sorted(mcaps, reverse=True)
    expected_keys = {
        "symbol",
        "company_name",
        "sector",
        "trade_date",
        "price",
        "market_cap",
        "price_change_1d_pct",
        "price_change_5d_pct",
        "price_change_1m_pct",
        "price_change_3m_pct",
        "avg_vol_20d",
        "vol_change_20d_pct",
    }
    assert set(data["items"][0].keys()) == expected_keys


def test_screener_range_filters(client: TestClient) -> None:
    """Verify numeric range filters constrain matching screener items accurately."""
    all_items = client.get("/api/screener").json()["items"]
    sorted_by_price = sorted(all_items, key=lambda x: x["price"])
    mid_price = sorted_by_price[2]["price"]

    resp = client.get(
        "/api/screener",
        params={"min_price": mid_price - 0.01, "max_price": mid_price + 0.01},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["total"] >= 1
    assert all(
        mid_price - 0.01 <= item["price"] <= mid_price + 0.01
        for item in body["items"]
    )

    # Filter using 1D, 5D, 1M, 3M, market cap, and 20D volume change bounds
    target = all_items[0]
    resp2 = client.get(
        "/api/screener",
        params={
            "min_market_cap": target["market_cap"] - 1.0,
            "max_market_cap": target["market_cap"] + 1.0,
            "min_price_change_1d": target["price_change_1d_pct"] - 0.01,
            "max_price_change_1d": target["price_change_1d_pct"] + 0.01,
            "min_price_change_5d": target["price_change_5d_pct"] - 0.01,
            "min_price_change_1m": target["price_change_1m_pct"] - 0.01,
            "min_price_change_3m": target["price_change_3m_pct"] - 0.01,
            "min_vol_change_20d": target["vol_change_20d_pct"] - 0.01,
            "max_vol_change_20d": target["vol_change_20d_pct"] + 0.01,
        },
    )
    assert resp2.status_code == 200
    assert [i["symbol"] for i in resp2.json()["items"]] == [target["symbol"]]


def test_screener_search_and_sector_filters(client: TestClient) -> None:
    """Verify case-insensitive substring search, wildcard escaping, and sector filter."""
    by_symbol = client.get("/api/screener", params={"search": "nv"}).json()
    assert [i["symbol"] for i in by_symbol["items"]] == ["NVDA"]

    by_name = client.get("/api/screener", params={"search": "micro"}).json()
    assert {i["symbol"] for i in by_name["items"]} == {"MSFT", "AMD"}

    # '%' must be escaped so it does not act as a match-all wildcard
    wildcard = client.get("/api/screener", params={"search": "%"}).json()
    assert wildcard["total"] == 0
    assert wildcard["items"] == []

    by_sector = client.get(
        "/api/screener", params={"sector": "consumer discretionary"}
    ).json()
    assert [i["symbol"] for i in by_sector["items"]] == ["TSLA"]


def test_screener_pagination_and_sorting(client: TestClient) -> None:
    """Verify `sort_by`, `sort_order`, `limit`, and `offset` pagination."""
    full_asc = client.get(
        "/api/screener",
        params={"sort_by": "price", "sort_order": "asc"},
    ).json()["items"]
    prices = [i["price"] for i in full_asc]
    assert prices == sorted(prices)

    page = client.get(
        "/api/screener",
        params={"sort_by": "price", "sort_order": "asc", "limit": 2, "offset": 1},
    ).json()
    assert page["total"] == 5
    assert page["limit"] == 2
    assert page["offset"] == 1
    assert [i["symbol"] for i in page["items"]] == [
        full_asc[1]["symbol"],
        full_asc[2]["symbol"],
    ]


def test_screener_rejects_invalid_sort_by(client: TestClient) -> None:
    """Verify SQL injection attempts on `sort_by` are rejected with 422."""
    resp = client.get(
        "/api/screener",
        params={"sort_by": "market_cap; DROP TABLE screener_latest"},
    )
    assert resp.status_code == 422

    # Table must still be intact
    health = client.get("/api/health")
    assert health.status_code == 200
    assert health.json()["total_stocks"] == 5


def test_screener_sanitizes_nan_inf_and_nulls_last(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify NaN/Inf serialize as null and NULL values sort last."""
    db_path = tmp_path / "edge.duckdb"
    conn = duckdb.connect(str(db_path))
    try:
        conn.execute(
            """
            CREATE TABLE screener_latest (
                symbol VARCHAR,
                trade_date DATE,
                company_name VARCHAR,
                sector VARCHAR,
                close DOUBLE,
                volume DOUBLE,
                shares_outstanding DOUBLE,
                market_cap DOUBLE,
                price_change_1d_pct DOUBLE,
                price_change_5d_pct DOUBLE,
                price_change_1m_pct DOUBLE,
                price_change_3m_pct DOUBLE,
                avg_vol_20d DOUBLE,
                vol_change_20d_pct DOUBLE
            );
            INSERT INTO screener_latest VALUES
                ('AAA', DATE '2026-12-07', 'Alpha', 'Tech', 100.0, 1000.0, 10.0, 1000.0, 'nan'::DOUBLE, 'inf'::DOUBLE, '-inf'::DOUBLE, NULL, 900.0, NULL),
                ('ZZZ', DATE '2026-12-07', 'Zeta', 'Tech', 50.0, 500.0, NULL, NULL, 1.5, 2.5, 3.5, 4.5, 500.0, 0.0);
            """
        )
    finally:
        conn.close()

    monkeypatch.setenv("STOCKS_DB_PATH", str(db_path))
    test_client = TestClient(app)
    resp = test_client.get("/api/screener", params={"sort_by": "market_cap", "sort_order": "asc"})
    assert resp.status_code == 200
    items = resp.json()["items"]
    assert [i["symbol"] for i in items] == ["AAA", "ZZZ"]
    assert items[0]["price_change_1d_pct"] is None
    assert items[0]["price_change_5d_pct"] is None
    assert items[0]["price_change_1m_pct"] is None
    assert items[1]["market_cap"] is None


def test_ohlcv_valid_symbol_ascending_and_days_filter(client: TestClient) -> None:
    """Verify `/api/stocks/{symbol}/ohlcv` uppercases ticker and returns ascending bars."""
    resp_365 = client.get("/api/stocks/aapl/ohlcv")
    assert resp_365.status_code == 200
    body_365 = resp_365.json()
    assert body_365["symbol"] == "AAPL"
    assert body_365["company_name"] == "Apple Inc."
    assert body_365["sector"] == "Technology"
    assert body_365["market_cap"] > 0

    bars_365 = body_365["bars"]
    assert len(bars_365) == 251
    times_365 = [b["time"] for b in bars_365]
    assert times_365 == sorted(times_365)
    assert times_365[-1] == "2026-12-07"
    assert set(bars_365[0].keys()) == {"time", "open", "high", "low", "close", "volume"}

    resp_90 = client.get("/api/stocks/AAPL/ohlcv", params={"days": 90})
    assert resp_90.status_code == 200
    bars_90 = resp_90.json()["bars"]
    assert 0 < len(bars_90) < len(bars_365)
    earliest = dt.date.fromisoformat(bars_90[0]["time"])
    latest = dt.date.fromisoformat(bars_90[-1]["time"])
    assert (latest - earliest).days <= 90


def test_ohlcv_unknown_symbol_returns_404(client: TestClient) -> None:
    """Verify unknown ticker symbols return HTTP 404."""
    resp = client.get("/api/stocks/DOESNOTEXIST/ohlcv")
    assert resp.status_code == 404


def test_missing_database_returns_503(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify missing DuckDB file produces HTTP 503 rather than an unhandled error."""
    monkeypatch.setenv("STOCKS_DB_PATH", str(tmp_path / "missing.duckdb"))
    test_client = TestClient(app)
    resp = test_client.get("/api/health")
    assert resp.status_code == 503
