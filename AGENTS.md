# Project Rules: US Stock Statistics Platform

## Tech Stack Invariants
- **ETL & Data:** Python 3.12+, Polars (not Pandas), DuckDB.
- **Backend:** FastAPI, Pydantic v2, read-only DuckDB connections for API routes.
- **Frontend:** React (Vite), TypeScript, Tailwind CSS, `lightweight-charts` (TradingView).
- **Data Window:** Default testing window is the trailing 12 months from the latest date in the dataset.

## Coding & Verification Standards
- Never commit raw Stooq `.zip` files or `.duckdb` database files (keep them in `data/` and add `data/` to `.gitignore`).
- Always write pytest unit tests for ETL transformations (price change %, 20-day volume change %, market cap calculation) using a small mock CSV fixture before running on the full dataset.
- When modifying UI components, verify rendering via browser preview/screenshots before finishing.