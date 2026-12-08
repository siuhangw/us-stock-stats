"""Read-only DuckDB connection management for the FastAPI backend."""

from __future__ import annotations

import os
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import duckdb
from fastapi import HTTPException, status

DEFAULT_DB_PATH = Path("data/stocks.duckdb")


def get_db_path() -> Path:
    """Resolve the DuckDB warehouse path from `STOCKS_DB_PATH` or default."""
    return Path(os.environ.get("STOCKS_DB_PATH", str(DEFAULT_DB_PATH)))


@contextmanager
def open_readonly_connection(
    db_path: Path | None = None,
) -> Iterator[duckdb.DuckDBPyConnection]:
    """Open a short-lived read-only DuckDB connection and close it on exit."""
    target = db_path or get_db_path()
    if not target.exists():
        raise FileNotFoundError(f"DuckDB database not found at {target}")
    conn = duckdb.connect(str(target), read_only=True)
    try:
        yield conn
    finally:
        conn.close()


def get_db() -> Iterator[duckdb.DuckDBPyConnection]:
    """FastAPI dependency yielding a per-request read-only DuckDB connection."""
    target = get_db_path()
    if not target.exists():
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"Stock database not found at '{target}'. Run setup-sample or ingest-full.",
        )
    with open_readonly_connection(target) as conn:
        yield conn
