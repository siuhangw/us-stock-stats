.PHONY: setup-sample ingest-full run-backend run-frontend test

setup-sample:
	python -m etl.ingest_stooq --sample

ingest-full:
	python -m etl.fetch_metadata
	python -m etl.ingest_stooq --zip data/raw/d_us_txt.zip

run-backend:
	uvicorn backend.main:app --reload --port 8000

run-frontend:
	cd frontend && npm run dev

test:
	pytest -v