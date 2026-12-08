"""US equities metadata enrichment for the DuckDB stock warehouse.

Fetches reference metadata (symbol, company_name, sector, shares_outstanding)
from NASDAQ's public stock screener API with a fallback to SEC EDGAR's
company_tickers.json endpoint. Results are cached locally as Parquet and
persisted into the `stock_metadata` table in DuckDB.
"""

from __future__ import annotations

import argparse
import logging
import ssl
import tempfile
from pathlib import Path
from typing import Any

import duckdb
import httpx
import polars as pl

logger = logging.getLogger(__name__)

NASDAQ_SCREENER_URL = (
    "https://api.nasdaq.com/api/screener/stocks?tableonly=true&limit=10000&download=true"
)
SEC_TICKERS_URL = "https://www.sec.gov/files/company_tickers.json"

DEFAULT_DB_PATH = Path("data/stocks.duckdb")
DEFAULT_CACHE_PATH = Path("data/raw/metadata_cache.parquet")
SAMPLE_METADATA_PATH = Path("tests/fixtures/metadata_sample.json")

NASDAQ_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9",
    "Origin": "https://www.nasdaq.com",
    "Referer": "https://www.nasdaq.com/",
}

SEC_HEADERS = {
    "User-Agent": "us-stock-stats/0.1 (contact@us-stock-stats.local)",
    "Accept": "application/json",
}

METADATA_SCHEMA: dict[str, pl.DataType] = {
    "symbol": pl.String,
    "company_name": pl.String,
    "sector": pl.String,
    "shares_outstanding": pl.Float64,
}


def empty_metadata_df() -> pl.DataFrame:
    """Return an empty Polars DataFrame matching the `stock_metadata` schema."""
    return pl.DataFrame(schema=METADATA_SCHEMA)


def _normalize_symbol(raw_symbol: object) -> str | None:
    """Normalize ticker symbol to match Stooq conventions (uppercase, '-' class sep)."""
    if raw_symbol is None:
        return None
    symbol = str(raw_symbol).strip().upper()
    if not symbol:
        return None
    if symbol.endswith(".US"):
        symbol = symbol[:-3]
    # NASDAQ uses '/' (e.g. BRK/B) whereas Stooq uses '-' (BRK-B).
    return symbol.replace("/", "-")


def _parse_numeric(value: object) -> float | None:
    """Parse formatted currency/numeric strings (e.g. '$230.10', '3,480,000') to float."""
    if value is None:
        return None
    if isinstance(value, (int, float)):
        num = float(value)
        return num if num > 0 else None
    cleaned = str(value).strip().replace("$", "").replace(",", "")
    if not cleaned or cleaned.upper() in {"N/A", "NA", "NONE", "NULL", "-"}:
        return None
    try:
        num = float(cleaned)
    except ValueError:
        return None
    return num if num > 0 else None


def _finalize_metadata_df(rows: list[dict[str, Any]]) -> pl.DataFrame:
    """Build a deduplicated, strictly typed Polars DataFrame from normalized rows."""
    if not rows:
        return empty_metadata_df()
    df = pl.DataFrame(rows, schema=METADATA_SCHEMA)
    return df.unique(subset=["symbol"], keep="first").sort("symbol")


def normalize_nasdaq_payload(payload: dict[str, Any]) -> pl.DataFrame:
    """Normalize NASDAQ screener JSON payload into the `stock_metadata` schema."""
    data = payload.get("data") or {}
    raw_rows = data.get("rows")
    if raw_rows is None and isinstance(data.get("table"), dict):
        raw_rows = data["table"].get("rows")
    if not isinstance(raw_rows, list):
        return empty_metadata_df()

    normalized: list[dict[str, Any]] = []
    for row in raw_rows:
        if not isinstance(row, dict):
            continue
        symbol = _normalize_symbol(row.get("symbol"))
        if not symbol:
            continue

        company_name = (row.get("name") or "").strip() or None
        sector = (row.get("sector") or "").strip() or None

        # Prefer explicit shares if present; otherwise derive from marketCap / lastsale.
        shares = _parse_numeric(row.get("sharesOutstanding") or row.get("shares_outstanding"))
        if shares is None:
            market_cap = _parse_numeric(row.get("marketCap"))
            last_sale = _parse_numeric(row.get("lastsale"))
            if market_cap is not None and last_sale is not None:
                shares = market_cap / last_sale

        normalized.append(
            {
                "symbol": symbol,
                "company_name": company_name,
                "sector": sector,
                "shares_outstanding": shares,
            }
        )
    return _finalize_metadata_df(normalized)


def normalize_sec_payload(payload: dict[str, Any]) -> pl.DataFrame:
    """Normalize SEC EDGAR `company_tickers.json` payload into `stock_metadata` schema."""
    if not isinstance(payload, dict):
        return empty_metadata_df()

    normalized: list[dict[str, Any]] = []
    for entry in payload.values():
        if not isinstance(entry, dict):
            continue
        symbol = _normalize_symbol(entry.get("ticker"))
        if not symbol:
            continue
        company_name = (entry.get("title") or "").strip() or None
        normalized.append(
            {
                "symbol": symbol,
                "company_name": company_name,
                "sector": None,
                "shares_outstanding": None,
            }
        )
    return _finalize_metadata_df(normalized)


def load_sample_metadata(sample_path: Path = SAMPLE_METADATA_PATH) -> pl.DataFrame:
    """Load offline sample metadata JSON into a normalized Polars DataFrame."""
    df = pl.read_json(sample_path)
    return df.select(
        pl.col("symbol").cast(pl.String).str.strip_chars().str.to_uppercase(),
        pl.col("company_name").cast(pl.String),
        pl.col("sector").cast(pl.String),
        pl.col("shares_outstanding").cast(pl.Float64),
    ).unique(subset=["symbol"], keep="first").sort("symbol")


def _default_http_client(timeout: float = 30.0) -> httpx.Client:
    """Create an httpx.Client using the OS trust store for TLS verification."""
    return httpx.Client(
        timeout=timeout,
        follow_redirects=True,
        verify=ssl.create_default_context(),
    )


def fetch_nasdaq_metadata(
    client: httpx.Client | None = None, timeout: float = 30.0
) -> pl.DataFrame:
    """Fetch and normalize equity metadata from NASDAQ's public screener endpoint."""
    owns_client = client is None
    http = client or _default_http_client(timeout=timeout)
    try:
        resp = http.get(NASDAQ_SCREENER_URL, headers=NASDAQ_HEADERS)
        resp.raise_for_status()
        return normalize_nasdaq_payload(resp.json())
    finally:
        if owns_client:
            http.close()


def fetch_sec_metadata(
    client: httpx.Client | None = None, timeout: float = 30.0
) -> pl.DataFrame:
    """Fetch and normalize ticker/company metadata from SEC EDGAR fallback endpoint."""
    owns_client = client is None
    http = client or _default_http_client(timeout=timeout)
    try:
        resp = http.get(SEC_TICKERS_URL, headers=SEC_HEADERS)
        resp.raise_for_status()
        return normalize_sec_payload(resp.json())
    finally:
        if owns_client:
            http.close()


def fetch_and_cache_metadata(
    *,
    sample: bool = False,
    refresh: bool = False,
    cache_path: Path = DEFAULT_CACHE_PATH,
    sample_path: Path = SAMPLE_METADATA_PATH,
    client: httpx.Client | None = None,
) -> pl.DataFrame:
    """Load metadata from sample fixtures, Parquet cache, NASDAQ API, or SEC EDGAR."""
    if sample:
        logger.info("Loading sample metadata from %s", sample_path)
        return load_sample_metadata(sample_path)

    if not refresh and cache_path.exists():
        logger.info("Loading cached metadata from %s", cache_path)
        return pl.read_parquet(cache_path).cast(METADATA_SCHEMA)

    df: pl.DataFrame | None = None
    try:
        nasdaq_df = fetch_nasdaq_metadata(client=client)
        if nasdaq_df.height > 0:
            logger.info("Fetched %d metadata rows from NASDAQ screener", nasdaq_df.height)
            df = nasdaq_df
        else:
            logger.warning("NASDAQ screener returned 0 rows; falling back to SEC EDGAR")
    except Exception as exc:  # noqa: BLE001
        logger.warning("NASDAQ screener fetch failed (%s); falling back to SEC EDGAR", exc)

    if df is None:
        df = fetch_sec_metadata(client=client)
        logger.info("Fetched %d metadata rows from SEC EDGAR fallback", df.height)

    cache_path.parent.mkdir(parents=True, exist_ok=True)
    df.write_parquet(cache_path)
    logger.info("Cached metadata to %s", cache_path)
    return df


def write_polars_table(
    conn: duckdb.DuckDBPyConnection,
    table_name: str,
    df: pl.DataFrame,
    columns_sql: str,
) -> int:
    """Materialize a Polars DataFrame into a DuckDB table via temp Parquet (no PyArrow)."""
    with tempfile.TemporaryDirectory() as tmpdir:
        parquet_path = Path(tmpdir) / f"{table_name}.parquet"
        df.write_parquet(parquet_path)
        conn.execute(
            f"CREATE OR REPLACE TABLE {table_name} AS "
            f"SELECT {columns_sql} FROM read_parquet(?)",
            [str(parquet_path)],
        )
    return int(conn.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0])


def write_metadata_to_duckdb(
    df: pl.DataFrame, db_path: Path = DEFAULT_DB_PATH
) -> int:
    """Persist normalized metadata into DuckDB `stock_metadata` table."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = duckdb.connect(str(db_path))
    try:
        row_count = write_polars_table(
            conn,
            "stock_metadata",
            df.cast(METADATA_SCHEMA),
            """
            CAST(symbol AS VARCHAR) AS symbol,
            CAST(company_name AS VARCHAR) AS company_name,
            CAST(sector AS VARCHAR) AS sector,
            CAST(shares_outstanding AS DOUBLE) AS shares_outstanding
            """,
        )
    finally:
        conn.close()
    return row_count


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse CLI arguments for metadata enrichment."""
    parser = argparse.ArgumentParser(description="Enrich US stock metadata into DuckDB.")
    parser.add_argument(
        "--sample",
        action="store_true",
        help="Load offline sample metadata fixture instead of calling external APIs.",
    )
    parser.add_argument(
        "--refresh",
        action="store_true",
        help="Ignore local Parquet cache and re-fetch metadata from upstream APIs.",
    )
    parser.add_argument(
        "--db",
        type=Path,
        default=DEFAULT_DB_PATH,
        help="Target DuckDB file path (default: data/stocks.duckdb).",
    )
    parser.add_argument(
        "--cache",
        type=Path,
        default=DEFAULT_CACHE_PATH,
        help="Parquet cache path (default: data/raw/metadata_cache.parquet).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """CLI entry point for metadata enrichment."""
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    args = parse_args(argv)
    df = fetch_and_cache_metadata(
        sample=args.sample,
        refresh=args.refresh,
        cache_path=args.cache,
    )
    count = write_metadata_to_duckdb(df, db_path=args.db)
    logger.info("Wrote %d rows to stock_metadata in %s", count, args.db)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
