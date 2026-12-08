# US Stock Statistics Platform

An open-source, self-hosted US equities screener and interactive charting platform powered by **Stooq** historical ASCII daily data (`d_us_txt.zip`), **Polars**, **DuckDB**, **FastAPI**, and **TradingView Lightweight Charts**.

> **Status:** Experimental / Local-first architecture designed for easy transition to public deployment.

---

## Core Features

- **Multi-Factor Stock Screener:** Filter US equities by **Market Cap**, **Price**, **Price Change %** (1D, 5D, 1M, 3M), and **Volume Change %** (relative to 20-day volume SMA).
- **Interactive Candlestick & Volume Charts:** Instant OHLCV rendering using Apache 2.0 licensed `lightweight-charts`.
- **Fast Local Analytics:** Vectorized ingestion via Polars and sub-millisecond analytical queries via embedded DuckDB.
- **Zero-Config Sample Mode:** Includes a 5-ticker fixture dataset (`--sample`) so the full stack can be tested immediately on any machine without downloading the full Stooq archive.

---

## Tech Stack

| Layer | Technology |
| :--- | :--- |
| **ETL & Data Processing** | Python 3.12+, Polars, DuckDB |
| **Metadata Enrichment** | SEC EDGAR Company Facts / NASDAQ Screener JSON (shares outstanding) |
| **Backend API** | FastAPI, Pydantic v2, Uvicorn |
| **Frontend & Charting** | React (Vite), TypeScript, Tailwind CSS, `lightweight-charts` |

---

## Database Architecture

The embedded DuckDB warehouse (`data/stocks.duckdb`) separates historical time-series bars from precomputed screener metrics for sub-millisecond filtering:

- **`daily_bars`**: Historical OHLCV records (`symbol`, `trade_date`, `open`, `high`, `low`, `close`, `volume`) filtered to the trailing 12 months.
- **`stock_metadata`**: Reference table (`symbol`, `company_name`, `sector`, `shares_outstanding`) used to compute real-time market capitalization.
- **`screener_latest`**: Materialized snapshot rebuilt after each ingestion run containing latest close price, market cap, 1D/5D/1M/3M price change %, and 20-day SMA volume change %.

---

## Project Structure

```text
us-stock-stats/
├── AGENTS.md               # Agentic IDE rules, stack invariants & Git guardrails
├── Makefile                # Cross-machine setup, ingestion, test & dev commands
├── README.md               # Project documentation & quickstart guide
├── data/
│   └── raw/                # Place downloaded Stooq d_us_txt.zip here (gitignored)
├── etl/                    # Stooq parser, metadata fetcher & metric calculations
├── backend/                # FastAPI REST endpoints & read-only DuckDB layer
├── frontend/               # Vite + React screener UI & candlestick chart viewer
└── tests/
    └── fixtures/           # Lightweight sample CSVs for fast pytest & bootstrap runs
```

---

## Quickstart (Multi-Machine Setup)

### 1. Clone & Install Dependencies

```bash
git clone https://github.com/<your-username>/us-stock-stats.git
cd us-stock-stats

# Create and activate Python virtual environment
python -m venv .venv
source .venv/bin/activate  # On Windows PowerShell: .venv\Scripts\Activate.ps1

# Install Python dependencies
pip install polars duckdb fastapi uvicorn httpx pytest

# Install frontend dependencies (once scaffolded in Sprint 3)
cd frontend && npm install && cd ..
```

### 2. Initialize Database

**Option A — Instant Sample Mode (No external download needed):**
Builds `data/stocks.duckdb` in ~1 second from committed fixtures in `tests/fixtures/`:
```bash
make setup-sample
```

**Option B — Full 12-Month Stooq Dataset:**
1. Download `d_us_txt.zip` from [Stooq Historical Database](https://stooq.com/db/h/) and save it to `data/raw/d_us_txt.zip`.
2. Run metadata enrichment and Stooq ingestion:
```bash
make ingest-full
```

### 3. Run Development Servers

```bash
# Terminal 1: Start FastAPI backend (Swagger UI at http://localhost:8000/docs)
make run-backend

# Terminal 2: Start Vite frontend (App at http://localhost:5173)
make run-frontend
```

### 4. Run Tests

```bash
make test
```

---

## Roadmap

- [x] **Sprint 0:** Repository setup, `.gitignore`, `AGENTS.md` guardrails, and multi-machine `Makefile`.
- [ ] **Sprint 1:** Stooq ASCII ZIP parser (`Polars`), metadata enrichment, and DuckDB schema (`etl/`).
- [ ] **Sprint 2:** FastAPI screener filtering & OHLCV chart data endpoints (`backend/`).
- [ ] **Sprint 3:** React + TypeScript screener UI and TradingView Lightweight Charts viewer (`frontend/`).
- [ ] **Sprint 4:** Docker Compose packaging, API caching/rate-limiting, and public VPS deployment prep.

---

## Data Source & Licensing Notice

- Historical daily OHLCV data is sourced from [Stooq](https://stooq.com/db/h/). Stooq's bulk historical files are intended for personal and educational experimentation; review Stooq's terms of service before redistributing raw or derived datasets on a public server.
- Source code in this repository is open-source under the MIT License.