# alpha-data-local

Standalone local data service extracted from `alpha-find-v2`.

Scope:

- local A-share raw data sync into DuckDB
- PIT reference staging for benchmark, industry, and market-event data
- `research_source.duckdb` construction from localized raw/reference data
- raw/research data quality audits
- local HTML dashboard and JSON summary API

Out of scope:

- descriptor research
- sleeve artifacts
- portfolio replay/backtests
- executable signals and live deployment

## Install

```bash
pip install -e .
```

Optional provider SDKs:

```bash
pip install -e ".[providers]"
```

## Basic Flow

```bash
alpha-data-local init
alpha-data-local sync --since 20240101 --only stock_basic,trade_cal,daily,adj_factor,daily_basic
alpha-data-local audit-data --raw-db output/raw.duckdb
alpha-data-local build-research-source-db --source-db output/raw.duckdb --target-db output/research_source.duckdb
alpha-data-local inspect-db --db output/research_source.duckdb
alpha-data-local export-dashboard --db output/research_source.duckdb --out output/dashboard.html
alpha-data-local serve --db output/research_source.duckdb --port 8765
```

The server exposes:

- `/` for the local dashboard
- `/api/summary` for a JSON table summary

## Boundary

This project owns data localization and display. Downstream research systems
should consume its DuckDB files and JSON audit artifacts instead of importing
its internals.
