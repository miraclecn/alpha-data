# Moved

The open-source data-foundation version of this project is now maintained as Market Loom:

https://github.com/miraclecn/market-loom

This repository is kept for historical reference.

---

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

## VPA/ML Compatible Flow

Raw-only flow builds daily PIT bars, but VPA/ML compatibility requires staged reference data
so `stock_bar_normalized_daily` can include stable industry and tradeability fields.

```bash
alpha-data-local sync --raw-db output/raw.duckdb

alpha-data-local build-reference-staging-db \
  --target-db output/pit_reference_staging.duckdb

alpha-data-local build-research-source-db \
  --source-db output/raw.duckdb \
  --target-db output/research_source.duckdb \
  --supplemental-db output/pit_reference_staging.duckdb

alpha-data-local check-research-source-contract \
  --db output/research_source.duckdb
```

Optional quality/exports:

```bash
alpha-data-local audit-market-data-quality \
  --db output/research_source.duckdb \
  --output-json output/market_data_quality.json \
  --max-unresolved-adj-factor-jump 0

alpha-data-local export-normalized-bars \
  --db output/research_source.duckdb \
  --output-dir output/exports/stock_bar_normalized_daily \
  --format parquet
```

Optional v2 benchmark helper views:

```bash
alpha-data-local build-research-source-db \
  --source-db output/raw.duckdb \
  --target-db output/research_source.duckdb \
  --supplemental-db output/pit_reference_staging.duckdb \
  --enable-benchmark-views

alpha-data-local check-research-source-contract \
  --db output/research_source.duckdb \
  --strict-benchmark-contract

alpha-data-local export-benchmark-views \
  --db output/research_source.duckdb \
  --output-dir output/exports/benchmark_views \
  --format parquet
```

See [VPA/ML Consumer Contract](/home/nan/alpha-data-local/docs/vpa_ml_consumer_contract.md).

`stock_bar_normalized_daily` preserves normalized bars even when source-data issues exist.
Downstream VPA/VPA-ML consumers should use `data_quality_usability_flags` from the
quality audit path to exclude quarantined adjustment-factor windows and restrict
execution when limit prices are missing.
The audit also flags incomplete trading dates so downstream daily universes can
exclude sparse cross-sections until the raw source is resynced.
The normalized `prev_close`, `limit_up`, and `limit_down` fields are on the same
price basis as normalized OHLC; raw execution limits remain in
`tradeability_state_daily`.
Industry names fall back to `industry_code` when names are unavailable. Missing
PIT industry matches are standardized to `industry_code='UNKNOWN'` and
`industry_name='UNKNOWN'`; this does not quarantine price data, but downstream
portfolio construction should constrain UNKNOWN industry exposure. Alpha-data
only publishes the standardized fields and quality flags.

`market_benchmark_daily` and `industry_benchmark_daily` are additive v2 helper
views for downstream relative-return label construction. They are off by default,
do not alter `stock_bar_normalized_daily`, and do not move ML labels, predictions,
portfolio targets, orders, or NAV into this project.

The server exposes:

- `/` for the local dashboard
- `/api/summary` for a JSON table summary

## Boundary

This project owns data localization and display. Downstream research systems
should consume its DuckDB files and JSON audit artifacts instead of importing
its internals.
