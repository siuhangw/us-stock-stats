# Project Rules: US Stock Statistics Platform

## Architecture & Tech Stack Invariants
- **Data Source:** Stooq daily historical ASCII database (`d_us_txt.zip`), enriched with US shares outstanding metadata (SEC EDGAR Company Facts API or NASDAQ public screener JSON) to compute Market Cap.
- **ETL & Analytics:** Python 3.12+, Polars (use Polars instead of Pandas), DuckDB.
- **Backend API:** FastAPI, Pydantic v2, read-only DuckDB connections (`read_only=True`) for all API endpoints.
- **Frontend UI:** React (Vite), TypeScript, Tailwind CSS, `lightweight-charts` (TradingView Apache 2.0) for candlestick and volume histogram rendering.
- **Testing Data Window:** Default ingestion window is the trailing 12 months from the latest date in the dataset.

## Directory Structure
- `data/raw/` — Raw downloaded Stooq `.zip` archives (gitignored).
- `data/stocks.duckdb` — Local DuckDB warehouse (`daily_bars`, `stock_metadata`, `screener_latest`) (gitignored).
- `etl/` — Ingestion, metadata enrichment, and metric calculation scripts.
- `backend/` — FastAPI application and read-only DB layer.
- `frontend/` — Vite + React + TypeScript UI.
- `tests/` — Pytest suite and lightweight 5-ticker CSV fixtures (`tests/fixtures/`).

## Coding, Testing & Verification Standards
- **Fast Verification Loop:** Always write `pytest` unit tests using small mock CSV fixtures in `tests/fixtures/` to verify math (1D/5D/1M/3M price change %, 20-day SMA volume change %, market cap) before running ETL on the full `d_us_txt.zip` dataset.
- **Bootstrap Support:** Maintain a `--sample` flag on `etl/ingest_stooq.py` (and a `Makefile` target `make setup-sample`) that builds `data/stocks.duckdb` in ~1 second from `tests/fixtures/` so the app can run immediately on a newly cloned machine without a full Stooq archive.
- **UI Verification:** When modifying frontend components, start the dev servers and verify chart rendering and layout via browser preview/screenshots before concluding.

## Git & Version Control Guardrails
- **Protect Repository Size:** Never stage or commit files inside `data/` (except `data/raw/.gitkeep`) or any file larger than 5 MB.
- **Safe Operations Only:** Never run `git push --force`, `git reset --hard`, or delete remote branches without explicit user approval.
- **Atomic Checkpoints:** After completing and verifying each sprint or feature (all tests passing), stage relevant files and create a descriptive commit (e.g., `feat(etl): add stooq ingestion and duckDB schema`). Report the commit hash in the Walkthrough artifact.
- **Branching:** Use `feat/<sprint-name>` branches for multi-file changes, merging into `main` only after verification passes.