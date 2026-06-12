# alpha-data VPA/ML Prerequisite Tasks

> **For Codex `/goal` execution in `miraclecn/alpha-data`**
>
> This task document prepares `alpha-data` as the canonical data-preparation layer for the downstream VPA-Enhanced ML Stock Selector.
>
> Boundary: `alpha-data` exposes stable source contracts and quality gates. It must not own VPA labels, rolling ML features, future-return labels, predictions, portfolio targets, orders, NAV, or backtest metrics.

---

## 0. Goal

Expose a stable normalized A-share daily stock-bar contract from `alpha-data`:

```text
raw / PIT source tables
        ↓
research_source.duckdb
        ↓
stock_bar_normalized_daily
        ↓
volume-price-analysis / ml_stock_selector
```

Deliverables:

1. `stock_bar_normalized_daily` view or table;
2. stable industry fields including `industry_name`;
3. research source contract checks;
4. tradeability quality gates;
5. README / CLI flow for building a VPA/ML-compatible research source.

---

## 1. Ownership Boundary

### alpha-data owns

```text
raw market data ingestion
PIT daily bars
adjusted OHLC fields
ST flags
suspension flags
limit-up / limit-down fields
trade calendar
security master
PIT industry / reference data
research_source.duckdb build
source-data quality audit
canonical normalized source views
```

### alpha-data must not own

```text
VPA labels
VPA sequence/state recognition
rolling liquidity such as adv20_amount
next-open strategy fields such as can_buy_next_open
future returns / rank labels
model training
predictions
portfolio targets
orders / positions / NAV
backtest metrics
```

---

## 2. Target Contract: `stock_bar_normalized_daily`

Required columns:

```text
trade_date
code
open
high
low
close
prev_close
volume
amount
turnover_rate
is_st
is_paused
limit_up
limit_down
industry_code
industry_name
```

Recommended mapping:

| Normalized column | Source |
|---|---|
| `trade_date` | `daily_bar_pit.trade_date` |
| `code` | `daily_bar_pit.security_id` |
| `open` | `daily_bar_pit.open_adj` |
| `high` | `daily_bar_pit.high_adj` |
| `low` | `daily_bar_pit.low_adj` |
| `close` | `daily_bar_pit.close_adj` |
| `prev_close` | `daily_bar_pit.pre_close * daily_bar_pit.adj_factor` |
| `volume` | `daily_bar_pit.volume_shares` |
| `amount` | `daily_bar_pit.turnover_value_cny` |
| `turnover_rate` | `daily_bar_pit.turnover_rate_pct` |
| `is_st` | `daily_bar_pit.is_st` |
| `is_paused` | `tradeability_state_daily.is_suspended` |
| `limit_up` | `tradeability_state_daily.up_limit` |
| `limit_down` | `tradeability_state_daily.down_limit` |
| `industry_code` | `industry_classification_pit.industry_code` |
| `industry_name` | `industry_classification_pit.industry_name` or enriched reference |

---

# Phase A1: Normalized Source Contract

## Milestone A1.1: Define Contract

### Task A1.1.1: Add normalized stock-bar contract constants

**Goal**  
Define the normalized-bar schema in code so downstream tests can assert it.

**Files**

```text
src/alpha_data_local/contracts.py
tests/test_research_source_contract.py
```

**Interface**

```python
NORMALIZED_STOCK_BAR_COLUMNS = [
    "trade_date", "code", "open", "high", "low", "close", "prev_close",
    "volume", "amount", "turnover_rate", "is_st", "is_paused",
    "limit_up", "limit_down", "industry_code", "industry_name",
]
```

**Acceptance**

- Constant exists and is importable.
- Test verifies order and required columns.
- No ML-derived fields appear in the contract.

---

## Milestone A1.2: Build normalized view/table

### Task A1.2.1: Materialize `stock_bar_normalized_daily`

**Goal**  
Create the normalized stock-bar contract during `build_research_source_db()`.

**Files**

```text
src/alpha_data_local/market_data_bootstrap.py
tests/test_stock_bar_normalized_daily.py
```

**Suggested SQL**

```sql
CREATE OR REPLACE VIEW stock_bar_normalized_daily AS
WITH industry AS (
    SELECT security_id, industry_code, industry_name, effective_at, removed_at
    FROM industry_classification_pit
)
SELECT
    d.trade_date AS trade_date,
    d.security_id AS code,
    d.open_adj AS open,
    d.high_adj AS high,
    d.low_adj AS low,
    d.close_adj AS close,
    d.pre_close * d.adj_factor AS prev_close,
    d.volume_shares AS volume,
    d.turnover_value_cny AS amount,
    d.turnover_rate_pct AS turnover_rate,
    COALESCE(d.is_st, FALSE) AS is_st,
    COALESCE(t.is_suspended, FALSE) AS is_paused,
    t.up_limit AS limit_up,
    t.down_limit AS limit_down,
    i.industry_code AS industry_code,
    i.industry_name AS industry_name
FROM daily_bar_pit d
LEFT JOIN tradeability_state_daily t
  ON t.security_id = d.security_id
 AND t.trade_date = d.trade_date
LEFT JOIN industry i
  ON i.security_id = d.security_id
 AND d.trade_date >= i.effective_at
 AND (i.removed_at IS NULL OR d.trade_date < i.removed_at);
```

**Rules**

- Use adjusted OHLC prices.
- Compute adjusted `prev_close` consistently.
- Do not include rolling fields, next-day fields, future labels, predictions, or backtest fields.

**Acceptance**

- `stock_bar_normalized_daily` exists after build.
- Required columns exist.
- Fixture verifies `prev_close = pre_close * adj_factor`.
- Fixture verifies pause/limit join.
- Test passes with and without industry rows.

---

### Task A1.2.2: Add contract-check CLI

**Goal**  
Provide an explicit command to validate research source compatibility.

**Files**

```text
src/alpha_data_local/cli.py
tests/test_cli_research_source_contract.py
```

**CLI**

```bash
alpha-data-local check-research-source-contract --db output/research_source.duckdb
```

**Behavior**

- Checks required base tables.
- Checks `stock_bar_normalized_daily`.
- Checks required columns.
- Emits clear diagnostics.
- Exits non-zero on hard contract failure.

**Acceptance**

- Valid fixture exits 0.
- Missing view exits non-zero.
- Missing price/tradeability columns fail.
- Missing `industry_name` can warn if `industry_code` exists.

---

# Phase A2: Industry Contract Stabilization

## Milestone A2.1: Ensure `industry_name`

### Task A2.1.1: Stabilize industry name availability

**Goal**  
Make industry name available for downstream reports and portfolio diagnostics.

**Files**

```text
src/alpha_data_local/reference_data_staging.py
src/alpha_data_local/market_data_bootstrap.py
tests/test_industry_classification_contract.py
```

**Options**

Preferred:

```text
industry_classification_pit includes industry_name
```

Fallback:

```text
industry_classification_pit_enriched view includes industry_name
```

**Acceptance**

- `stock_bar_normalized_daily.industry_code` exists.
- `stock_bar_normalized_daily.industry_name` exists.
- PIT effective-date join is tested.
- Missing industry data is explicit, not silent.

---

## Milestone A2.2: Supplemental reference flow

### Task A2.2.1: Document VPA/ML-compatible build path

**Goal**  
Make the README flow produce a research source that contains industry and tradeability data.

**Files**

```text
README.md
src/alpha_data_local/cli.py
```

**README command flow**

```bash
alpha-data-local sync --raw-db output/raw.duckdb

alpha-data-local build-reference-staging-db   --raw-db output/raw.duckdb   --output-db output/pit_reference_staging.duckdb

alpha-data-local build-research-source-db   --raw-db output/raw.duckdb   --output-db output/research_source.duckdb   --supplemental-db output/pit_reference_staging.duckdb

alpha-data-local check-research-source-contract   --db output/research_source.duckdb
```

**Acceptance**

- README distinguishes raw-only flow from VPA/ML-compatible flow.
- CLI help documents `--supplemental-db`.
- New user can produce a DB with normalized bars and industry fields.

---

# Phase A3: Quality and CI Gates

## Milestone A3.1: Tradeability quality

### Task A3.1.1: Add tradeability quality gate

**Goal**  
Expose whether pause/limit rows are official or fallback-derived.

**Files**

```text
src/alpha_data_local/market_data_quality.py
src/alpha_data_local/cli.py
tests/test_tradeability_quality_gate.py
```

**Metrics**

```text
tradeability_total_rows
tradeability_official_rows
tradeability_ohlc_fallback_rows
tradeability_missing_limit_rows
tradeability_missing_suspend_rows
official_ratio
fallback_ratio
```

**CLI**

```bash
alpha-data-local audit-market-data-quality   --db output/research_source.duckdb   --output-json output/market_data_quality.json
```

Optional thresholds:

```bash
alpha-data-local audit-market-data-quality   --db output/research_source.duckdb   --min-official-ratio 0.80   --fail-on-missing-limit
```

**Acceptance**

- Report includes official/fallback counts.
- CLI can warn or fail based on thresholds.
- Tests cover threshold behavior.

---

## Milestone A3.2: CI fixtures

### Task A3.2.1: Add minimal research-source fixture

**Goal**  
Create a small deterministic DB fixture covering the fields downstream ML needs.

**Files**

```text
tests/fixtures/research_source_fixture.py
tests/test_research_source_contract.py
```

**Fixture must include**

```text
2 securities
25 trading days
one suspended next day
one next-day limit-up open
one next-day limit-down open
one industry change
one ST row
```

**Acceptance**

- Fixture builds without external credentials.
- Normalized view has expected columns.
- Quality audit runs on fixture.
- CI passes.

---

# Phase A4: Documentation and Handoff

## Milestone A4.1: Consumer contract doc

### Task A4.1.1: Add VPA/ML consumer contract document

**Files**

```text
docs/vpa_ml_consumer_contract.md
README.md
```

**Document sections**

```text
1. alpha-data responsibilities
2. downstream VPA responsibilities
3. downstream ML responsibilities
4. stock_bar_normalized_daily schema
5. field mappings from PIT tables
6. fields intentionally not provided by alpha-data
7. quality report interpretation
8. known limitations
```

**Must explicitly say alpha-data does not provide**

```text
adv20_amount
next_trade_date
next_open
next_limit_up
next_limit_down
next_is_paused
can_buy_next_open
can_sell_next_open
future_ret
future_score
rank_label
predictions
portfolio targets
orders
NAV
```

**Acceptance**

- README links the doc.
- Doc includes schema and non-owned fields list.

---

## Milestone A4.2: Optional export

### Task A4.2.1: Export normalized bars

**Goal**  
Allow downstream repos to consume snapshots without opening DuckDB directly.

**Files**

```text
src/alpha_data_local/cli.py
tests/test_export_normalized_bars.py
```

**CLI**

```bash
alpha-data-local export-normalized-bars   --db output/research_source.duckdb   --output-dir output/exports/stock_bar_normalized_daily   --format parquet
```

**Acceptance**

- Export writes Parquet or CSV.
- Required columns preserved.
- Readback test passes.

**Priority**  
Optional / low. Do not block VPA-ML implementation.

---

# Verification Commands

```bash
# Phase A1
python -m pytest   tests/test_research_source_contract.py   tests/test_stock_bar_normalized_daily.py   tests/test_cli_research_source_contract.py   -v

# Phase A2
python -m pytest tests/test_industry_classification_contract.py -v

# Phase A3
python -m pytest   tests/test_tradeability_quality_gate.py   tests/test_research_source_contract.py   -v

# Phase A4
python -m pytest tests/test_export_normalized_bars.py -v

# Final
python -m pytest tests -v
```

---

# Commit Discipline

Each task should end with one commit.

Commit message format:

```text
<imperative summary>

<why this task exists>

Constraint: alpha-data exposes source contracts but not strategy-derived fields
Confidence: <high|medium|low>
Scope-risk: <narrow|moderate|broad>
Tested: <exact command>
```
