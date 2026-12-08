.PHONY: setup-sample ingest-full run-backend run-frontend test

PYTHON := $(if $(wildcard .venv/Scripts/python.exe),.venv/Scripts/python.exe,$(if $(wildcard .venv/bin/python),.venv/bin/python,python))

setup-sample:
	$(PYTHON) -m etl.ingest_stooq --sample

ingest-full:
	$(PYTHON) -m etl.fetch_metadata
	$(PYTHON) -m etl.ingest_stooq --zip data/raw/d_us_txt.zip

run-backend:
	$(PYTHON) -m uvicorn backend.main:app --reload --port 8000

run-frontend:
	cd frontend && npm run dev

test:
	$(PYTHON) -m pytest -v