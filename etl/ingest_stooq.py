"""Stooq daily historical OHLCV ingestion and metric computation.

Reads Stooq ASCII `.txt` files either from the offline 5-ticker sample
directory (`--sample`) or directly in memory from `d_us_txt.zip` (`--zip`),
filters to the trailing 12 months from the dataset's latest trade date,
computes vectorized price/volume change metrics in Polars, and materializes
`daily_bars`, `stock_metadata`, and `screener_latest` in DuckDB.
"""

from __future__ import annotations

import argparse
import datetime as dt
import io
import logging
import zipfile
from collections.abc import Iterable
from pathlib import Path

import duckdb
import polars as pl

from etl.fetch_metadata import (
    DEFAULT_CACHE_PATH,
    DEFAULT_DB_PATH,
    METADATA_SCHEMA,
    SAMPLE_METADATA_PATH,
    empty_metadata_df,
    load_sample_metadata,
    write_polars_table,
)

logger = logging.getLogger(__name__)

SAMPLE_STOOQ_DIR = Path("tests/fixtures/stooq_sample")

STOOQ_RAW_COLUMNS = [
    "raw_ticker",
    "per",
    "raw_date",
    "time",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "openint",
]

STOOQ_RAW_SCHEMA: dict[str, pl.DataType] = {
    "raw_ticker": pl.String,
    "per": pl.String,
    "raw_date": pl.String,
    "time": pl.String,
    "open": pl.Float64,
    "high": pl.Float64,
    "low": pl.Float64,
    "close": pl.Float64,
    "volume": pl.Float64,
    "openint": pl.Float64,
}

DAILY_BARS_SCHEMA: dict[str, pl.DataType] = {
    "symbol": pl.String,
    "trade_date": pl.Date,
    "open": pl.Float64,
    "high": pl.Float64,
    "low": pl.Float64,
    "close": pl.Float64,
    "volume": pl.Float64,
}

CHUNK_BYTE_LIMIT = 32 * 1024 * 1024  # 32 MB uncompressed CSV chunks


def _empty_daily_bars_df() -> pl.DataFrame:
    """Return an empty Polars DataFrame matching the `daily_bars` schema."""
    return pl.DataFrame(schema=DAILY_BARS_SCHEMA)


def _normalize_chunk(raw_csv_bytes: bytes) -> pl.DataFrame:
    """Parse concatenated headerless Stooq CSV bytes into normalized bar columns."""
    if not raw_csv_bytes:
        return _empty_daily_bars_df()

    df = pl.read_csv(
        io.BytesIO(raw_csv_bytes),
        has_header=False,
        new_columns=STOOQ_RAW_COLUMNS,
        schema_overrides=STOOQ_RAW_SCHEMA,
        ignore_errors=True,
    )
    if df.height == 0:
        return _empty_daily_bars_df()

    return (
        df.select(
            pl.col("raw_ticker")
            .str.strip_chars()
            .str.to_uppercase()
            .str.replace(r"\.US$", "")
            .alias("symbol"),
            pl.col("raw_date")
            .str.strip_chars()
            .str.to_date("%Y%m%d", strict=False)
            .alias("trade_date"),
            pl.col("open"),
            pl.col("high"),
            pl.col("low"),
            pl.col("close"),
            pl.col("volume"),
        )
        .filter(
            pl.col("symbol").is_not_null()
            & (pl.col("symbol") != "")
            & pl.col("trade_date").is_not_null()
            & pl.col("close").is_not_null()
            & pl.col("volume").is_not_null()
        )
    )


def _iter_sample_files(sample_dir: Path) -> Iterable[bytes]:
    """Yield raw file bytes for every `.txt` file in the sample directory."""
    if not sample_dir.exists():
        raise FileNotFoundError(f"Sample directory not found: {sample_dir}")
    for path in sorted(sample_dir.glob("*.txt")):
        yield path.read_bytes()


def _iter_zip_files(zip_path: Path) -> Iterable[bytes]:
    """Stream raw `.txt` entry bytes directly from a Stooq `.zip` archive."""
    if not zip_path.exists():
        raise FileNotFoundError(f"Stooq zip archive not found: {zip_path}")
    with zipfile.ZipFile(zip_path, "r") as zf:
        for info in zf.infolist():
            if info.is_dir() or not info.filename.lower().endswith(".txt"):
                continue
            if info.file_size <= 0:
                continue
            yield zf.read(info.filename)


def parse_stooq_stream(
    raw_files: Iterable[bytes], trailing_days: int = 365
) -> pl.DataFrame:
    """Parse Stooq `.txt` payloads in bounded chunks and keep trailing 12 months."""
    buffer = bytearray()
    chunks: list[pl.DataFrame] = []
    running_max_date: dt.date | None = None

    def flush_buffer() -> None:
        nonlocal running_max_date
        if not buffer:
            return
        chunk_df = _normalize_chunk(bytes(buffer))
        buffer.clear()
        if chunk_df.height == 0:
            return
        chunk_max = chunk_df["trade_date"].max()
        if isinstance(chunk_max, dt.date):
            if running_max_date is None or chunk_max > running_max_date:
                running_max_date = chunk_max
        # Conservative pre-filter: running_max_date <= global_max_date, so rows
        # older than running_max_date - trailing_days can never survive the final cutoff.
        if running_max_date is not None:
            safe_cutoff = running_max_date - dt.timedelta(days=trailing_days)
            chunk_df = chunk_df.filter(pl.col("trade_date") >= safe_cutoff)
        if chunk_df.height > 0:
            chunks.append(chunk_df)

    for raw in raw_files:
        lines = raw.splitlines()
        if len(lines) < 2:
            continue
        data_lines = lines[1:] if lines[0].lstrip().startswith(b"<TICKER>") else lines
        for line in data_lines:
            if line.strip():
                buffer.extend(line)
                buffer.append(10)  # '\n'
        if len(buffer) >= CHUNK_BYTE_LIMIT:
            flush_buffer()

    flush_buffer()

    if not chunks:
        return _empty_daily_bars_df()

    combined = pl.concat(chunks, how="vertical")
    global_max_date = combined["trade_date"].max()
    if isinstance(global_max_date, dt.date):
        cutoff = global_max_date - dt.timedelta(days=trailing_days)
        combined = combined.filter(pl.col("trade_date") >= cutoff)

    return (
        combined.unique(subset=["symbol", "trade_date"], keep="last")
        .sort(["symbol", "trade_date"])
    )


def _pct_change_expr(col_name: str, periods: int) -> pl.Expr:
    """Return a null-safe Polars percentage change expression over `symbol`."""
    prev = pl.col(col_name).shift(periods).over("symbol")
    return (
        pl.when(prev.is_not_null() & (prev > 0))
        .then((pl.col(col_name) - prev) / prev * 100.0)
        .otherwise(None)
    )


def compute_screener_metrics(bars_df: pl.DataFrame) -> pl.DataFrame:
    """Compute vectorized price and volume SMA metrics partitioned by `symbol`."""
    if bars_df.height == 0:
        return bars_df.with_columns(
            pl.lit(None, dtype=pl.Float64).alias("price_change_1d_pct"),
            pl.lit(None, dtype=pl.Float64).alias("price_change_5d_pct"),
            pl.lit(None, dtype=pl.Float64).alias("price_change_1m_pct"),
            pl.lit(None, dtype=pl.Float64).alias("price_change_3m_pct"),
            pl.lit(None, dtype=pl.Float64).alias("avg_vol_20d"),
            pl.lit(None, dtype=pl.Float64).alias("vol_change_20d_pct"),
        )

    sorted_df = bars_df.sort(["symbol", "trade_date"])
    with_avg = sorted_df.with_columns(
        _pct_change_expr("close", 1).alias("price_change_1d_pct"),
        _pct_change_expr("close", 5).alias("price_change_5d_pct"),
        _pct_change_expr("close", 21).alias("price_change_1m_pct"),
        _pct_change_expr("close", 63).alias("price_change_3m_pct"),
        pl.col("volume")
        .rolling_mean(window_size=20)
        .over("symbol")
        .alias("avg_vol_20d"),
    )
    return with_avg.with_columns(
        pl.when(pl.col("avg_vol_20d").is_not_null() & (pl.col("avg_vol_20d") > 0))
        .then((pl.col("volume") - pl.col("avg_vol_20d")) / pl.col("avg_vol_20d") * 100.0)
        .otherwise(None)
        .alias("vol_change_20d_pct")
    )


def build_screener_latest(
    metrics_df: pl.DataFrame, metadata_df: pl.DataFrame
) -> pl.DataFrame:
    """Take latest trade_date per symbol, join metadata, and compute market_cap."""
    latest = (
        metrics_df.sort(["symbol", "trade_date"])
        .group_by("symbol", maintain_order=True)
        .last()
    )
    meta_clean = metadata_df.cast(METADATA_SCHEMA).unique(subset=["symbol"], keep="first")
    joined = latest.join(meta_clean, on="symbol", how="left")
    return joined.with_columns(
        pl.when(
            pl.col("shares_outstanding").is_not_null()
            & (pl.col("shares_outstanding") > 0)
        )
        .then(pl.col("close") * pl.col("shares_outstanding"))
        .otherwise(None)
        .alias("market_cap")
    ).select(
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
    )


def _resolve_metadata(
    *,
    conn: duckdb.DuckDBPyConnection,
    sample: bool,
    sample_metadata_path: Path,
    cache_path: Path,
) -> pl.DataFrame:
    """Resolve `stock_metadata` for sample mode or existing DuckDB/Parquet cache."""
    if sample:
        return load_sample_metadata(sample_metadata_path)

    tables = {row[0] for row in conn.execute("SHOW TABLES").fetchall()}
    if "stock_metadata" in tables:
        rows = conn.execute(
            "SELECT symbol, company_name, sector, shares_outstanding FROM stock_metadata"
        ).fetchall()
        if rows:
            return pl.DataFrame(rows, schema=METADATA_SCHEMA, orient="row")

    if cache_path.exists():
        logger.info("Loading metadata cache from %s", cache_path)
        return pl.read_parquet(cache_path).cast(METADATA_SCHEMA)

    logger.warning("No stock_metadata found in DB or cache; using empty metadata table")
    return empty_metadata_df()


def run_ingestion(
    *,
    sample: bool = False,
    zip_path: Path | None = None,
    db_path: Path = DEFAULT_DB_PATH,
    sample_dir: Path = SAMPLE_STOOQ_DIR,
    sample_metadata_path: Path = SAMPLE_METADATA_PATH,
    cache_path: Path = DEFAULT_CACHE_PATH,
) -> dict[str, int]:
    """Execute end-to-end Stooq ingestion and write warehouse tables to DuckDB."""
    if sample:
        logger.info("Ingesting sample Stooq fixtures from %s", sample_dir)
        bars_df = parse_stooq_stream(_iter_sample_files(sample_dir))
    elif zip_path is not None:
        logger.info("Ingesting Stooq archive in memory from %s", zip_path)
        bars_df = parse_stooq_stream(_iter_zip_files(zip_path))
    else:
        raise ValueError("Either sample=True or zip_path must be provided.")

    metrics_df = compute_screener_metrics(bars_df)

    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = duckdb.connect(str(db_path))
    try:
        metadata_df = _resolve_metadata(
            conn=conn,
            sample=sample,
            sample_metadata_path=sample_metadata_path,
            cache_path=cache_path,
        )
        screener_df = build_screener_latest(metrics_df, metadata_df)

        counts = {
            "daily_bars": write_polars_table(
                conn,
                "daily_bars",
                bars_df.cast(DAILY_BARS_SCHEMA),
                """
                CAST(symbol AS VARCHAR) AS symbol,
                CAST(trade_date AS DATE) AS trade_date,
                CAST(open AS DOUBLE) AS open,
                CAST(high AS DOUBLE) AS high,
                CAST(low AS DOUBLE) AS low,
                CAST(close AS DOUBLE) AS close,
                CAST(volume AS DOUBLE) AS volume
                """,
            ),
            "stock_metadata": write_polars_table(
                conn,
                "stock_metadata",
                metadata_df.cast(METADATA_SCHEMA),
                """
                CAST(symbol AS VARCHAR) AS symbol,
                CAST(company_name AS VARCHAR) AS company_name,
                CAST(sector AS VARCHAR) AS sector,
                CAST(shares_outstanding AS DOUBLE) AS shares_outstanding
                """,
            ),
            "screener_latest": write_polars_table(
                conn,
                "screener_latest",
                screener_df,
                """
                CAST(symbol AS VARCHAR) AS symbol,
                CAST(trade_date AS DATE) AS trade_date,
                CAST(company_name AS VARCHAR) AS company_name,
                CAST(sector AS VARCHAR) AS sector,
                CAST(close AS DOUBLE) AS close,
                CAST(volume AS DOUBLE) AS volume,
                CAST(shares_outstanding AS DOUBLE) AS shares_outstanding,
                CAST(market_cap AS DOUBLE) AS market_cap,
                CAST(price_change_1d_pct AS DOUBLE) AS price_change_1d_pct,
                CAST(price_change_5d_pct AS DOUBLE) AS price_change_5d_pct,
                CAST(price_change_1m_pct AS DOUBLE) AS price_change_1m_pct,
                CAST(price_change_3m_pct AS DOUBLE) AS price_change_3m_pct,
                CAST(avg_vol_20d AS DOUBLE) AS avg_vol_20d,
                CAST(vol_change_20d_pct AS DOUBLE) AS vol_change_20d_pct
                """,
            ),
        }
    finally:
        conn.close()

    logger.info("DuckDB warehouse built at %s: %s", db_path, counts)
    return counts


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse CLI arguments for Stooq ingestion."""
    parser = argparse.ArgumentParser(
        description="Ingest Stooq daily OHLCV data into DuckDB."
    )
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument(
        "--sample",
        action="store_true",
        help="Ingest 5-ticker sample fixtures from tests/fixtures/stooq_sample/.",
    )
    source.add_argument(
        "--zip",
        type=Path,
        dest="zip_path",
        help="Path to Stooq d_us_txt.zip archive.",
    )
    parser.add_argument(
        "--db",
        type=Path,
        default=DEFAULT_DB_PATH,
        help="Target DuckDB file path (default: data/stocks.duckdb).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """CLI entry point for Stooq ingestion."""
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    args = parse_args(argv)
    run_ingestion(sample=args.sample, zip_path=args.zip_path, db_path=args.db)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
