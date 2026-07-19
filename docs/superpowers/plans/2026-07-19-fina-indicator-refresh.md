# Fina Indicator Refresh Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Repair the confirmed `20260425`-to-present `fina_indicator` announcement gap, audit older 2024+ history before changing it, and keep the 14 QMT fundamental inputs current with daily disclosure-driven refreshes plus a Friday full-universe reconciliation.

**Architecture:** Keep the ordinary Tushare access logic in `TushareAdapter`, where disclosure candidates and adaptive stock-code/date splitting can be tested offline. The existing orchestrator remains responsible for transactional DuckDB upserts and sync state, with `fina_indicator` receiving a seven-day scan overlap and a successful-through-date cursor. The existing 17:00 preparation script selects daily or Friday reconciliation mode and continues to rebuild `research_source.duckdb`; a separate audit/repair command compares older live keys before any historical write.

**Tech Stack:** Python 3.11+, pandas, DuckDB, pytest, Tushare ordinary `pro.fina_indicator` and `pro.disclosure_date` endpoints, cron.

## Global Constraints

- The confirmed missing announcement range starts at `20260425`; do not presume all data from `20240101` is missing.
- Use only ordinary `pro.fina_indicator` with a non-empty `ts_code`; never call `fina_indicator_vip`.
- Treat every response with at least 100 rows as potentially truncated and split it before accepting data.
- Scheduled daily scans overlap seven calendar days; Friday reconciliation scans the stock universe over 550 report-period days.
- Preserve the storage key `(ts_code, end_date, ann_date)` and all 14 QMT fundamental fields.
- Do not write to QMT files, processes, orders, positions, or account state.
- Preserve unrelated dirty working-tree changes and stage only files belonging to this repair.

---

### Task 1: Ordinary-endpoint candidate and adaptive fetch logic

**Files:**
- Modify: `tests/test_tushare_adapter_fundamentals.py`
- Modify: `src/alpha_data_local/data_ingest/adapters/tushare_adapter.py`

**Interfaces:**
- Produces: `_fetch_fina_indicator_frames(pro, ts_codes, start_date, end_date, row_cap=100) -> Iterator[Any]`.
- Produces: `_fina_indicator_disclosure_candidates(pro, since, until) -> list[str]`.
- Produces: `_fina_indicator_stock_universe(pro) -> list[str]`.
- Produces: `TushareAdapter(..., fina_indicator_mode="daily", fina_indicator_report_since=None)`.

- [ ] **Step 1: Replace the incorrect-announcement-query test with failing ordinary-endpoint tests**

```python
def test_fina_indicator_daily_uses_disclosures_and_non_empty_codes() -> None:
    client = RecordingFinaIndicatorClient()
    adapter = TushareAdapter(_client=client, fina_indicator_mode="daily")
    rows = list(adapter.fetch("fina_indicator", since="20260423", until="20260424", full=False))
    assert {row["ann_date"] for row in rows} == {"20260423", "20260424"}
    assert all(call["ts_code"] for call in client.fina_calls)
    assert all("ann_date" not in call for call in client.fina_calls)

def test_fina_indicator_splits_a_capped_stock_batch() -> None:
    client = CappedBatchClient()
    rows = list(TushareAdapter(_client=client).fetch(
        "fina_indicator", since="20260424", until="20260424", full=False,
    ))
    assert len(rows) == 2
    assert client.batch_sizes == [2, 1, 1]

def test_fina_indicator_splits_a_capped_single_stock_date_window() -> None:
    client = CappedSingleStockClient()
    list(TushareAdapter(
        _client=client,
        fina_indicator_report_since="20240101",
    ).fetch("fina_indicator", since="20260424", until="20260424", full=False))
    assert client.windows[0] == ("20240101", "20260424")
    assert len(client.windows) > 1
```

- [ ] **Step 2: Run the focused tests and verify RED**

Run: `PYTHONPATH=src python -m pytest tests/test_tushare_adapter_fundamentals.py -q`

Expected: FAIL because the constructor options and disclosure/adaptive helpers do not exist and the existing handler still calls `fina_indicator(ann_date=...)`.

- [ ] **Step 3: Implement candidate discovery, adaptive splitting, filtering, and key deduplication**

```python
_FINA_INDICATOR_BATCH_SIZE = 10
_FINA_INDICATOR_ROW_CAP = 100
_FINA_INDICATOR_LOOKBACK_DAYS = 550

def _fetch_fina_indicator_frames(pro, *, ts_codes, start_date, end_date, row_cap=100):
    frame = _call_api(
        pro.fina_indicator,
        ts_code=",".join(ts_codes),
        start_date=start_date,
        end_date=end_date,
    )
    if frame is None or len(frame) < row_cap:
        if frame is not None and not frame.empty:
            yield frame
        return
    if len(ts_codes) > 1:
        midpoint = len(ts_codes) // 2
        yield from _fetch_fina_indicator_frames(
            pro, ts_codes=ts_codes[:midpoint], start_date=start_date,
            end_date=end_date, row_cap=row_cap,
        )
        yield from _fetch_fina_indicator_frames(
            pro, ts_codes=ts_codes[midpoint:], start_date=start_date,
            end_date=end_date, row_cap=row_cap,
        )
        return
    if start_date == end_date:
        raise AdapterSchemaMismatchError("fina_indicator response remains capped for one stock and one date")
    start_value = datetime.strptime(start_date, "%Y%m%d").date()
    end_value = datetime.strptime(end_date, "%Y%m%d").date()
    midpoint = start_value + (end_value - start_value) // 2
    right_start = midpoint + timedelta(days=1)
    yield from _fetch_fina_indicator_frames(
        pro, ts_codes=ts_codes, start_date=start_date,
        end_date=midpoint.strftime("%Y%m%d"), row_cap=row_cap,
    )
    yield from _fetch_fina_indicator_frames(
        pro, ts_codes=ts_codes, start_date=right_start.strftime("%Y%m%d"),
        end_date=end_date, row_cap=row_cap,
    )
```

The daily handler must query `disclosure_date(actual_date=...)`, deduplicate candidate codes, fetch a 550-day report window (or the explicit repair override), retain only `scan_since <= ann_date <= scan_until`, and emit one row per `(ts_code, end_date, ann_date)`. Weekly mode must use the Tushare stock universe and omit the announcement-date filter.

- [ ] **Step 4: Run focused tests and verify GREEN**

Run: `PYTHONPATH=src python -m pytest tests/test_tushare_adapter_fundamentals.py -q`

Expected: all tests in the module PASS and recorded calls contain non-empty `ts_code`, `start_date`, and `end_date` only.

### Task 2: Seven-day scan cursor and zero-row success semantics

**Files:**
- Modify: `tests/test_data_ingest_wave4_to_6.py`
- Modify: `src/alpha_data_local/data_ingest/orchestrator.py`

**Interfaces:**
- Consumes: `DATASET_INCREMENTAL_AXIS["fina_indicator"] == "ann_date"`.
- Produces: `_effective_since("fina_indicator", state, cli_since)` with an explicit-repair override or seven-day overlap.
- Produces: successful `fina_indicator` state whose `last_trade_date` equals the requested `until`, including zero-row runs.

- [ ] **Step 1: Write failing cursor tests**

```python
def test_fina_indicator_reuses_seven_calendar_days(self) -> None:
    state = self._make_state("20260719", "20260331")
    self.assertEqual(_effective_since("fina_indicator", state, None), "20260714")

def test_fina_indicator_explicit_repair_since_is_honored(self) -> None:
    state = self._make_state("20260719", "20260331")
    self.assertEqual(_effective_since("fina_indicator", state, "20260425"), "20260425")

def test_successful_empty_fina_scan_advances_through_until(self) -> None:
    state = self._make_state("20260424", "20260331")
    new_state = _state_after_success(
        dataset_id="fina_indicator",
        previous=state,
        until="20260719",
        total_rows=0,
    )
    self.assertEqual(new_state.last_trade_date, "20260719")
```

- [ ] **Step 2: Run the focused tests and verify RED**

Run: `PYTHONPATH=src python -m pytest tests/test_data_ingest_wave4_to_6.py -q`

Expected: overlap and zero-row cursor assertions FAIL under the one-day/max-row cursor behavior.

- [ ] **Step 3: Implement the cursor rules**

```python
if dataset_id == "fina_indicator":
    if cli_since is not None:
        return cli_since
    if state is None or state.last_trade_date is None:
        return None
    last_scan = datetime.strptime(state.last_trade_date, "%Y%m%d").date()
    return (last_scan - timedelta(days=6)).strftime("%Y%m%d")
```

After a successful `fina_indicator` sync, set `new_state.last_trade_date = until or today`; do this even when `total_rows == 0`. Retain the existing row-derived cursor behavior for every other dataset and retain the previous cursor on failure.

- [ ] **Step 4: Run focused tests and verify GREEN**

Run: `PYTHONPATH=src python -m pytest tests/test_data_ingest_wave4_to_6.py -q`

Expected: all tests in the module PASS.

### Task 3: Scheduled daily/Friday mode and verified account tier

**Files:**
- Create: `tests/test_sync_tushare_incremental_script.py`
- Modify: `scripts/sync_tushare_incremental.py`
- Modify: `src/alpha_data_local/cli.py`
- Modify: `config/data_sources.toml`
- Modify: `src/alpha_data_local/data_ingest/templates/data_sources.toml.template`

**Interfaces:**
- Produces: `_resolve_fina_indicator_mode(until: str, requested: str) -> str` returning `weekly` on Friday in `auto` mode and `daily` otherwise.
- Produces CLI options `--fina-indicator-mode {daily,weekly}` and `--fina-indicator-report-since YYYYMMDD`.

- [ ] **Step 1: Write failing mode-selection tests**

```python
def test_auto_mode_uses_weekly_reconciliation_on_friday() -> None:
    assert _resolve_fina_indicator_mode("20260717", "auto") == "weekly"

def test_auto_mode_uses_daily_refresh_on_other_weekdays() -> None:
    assert _resolve_fina_indicator_mode("20260716", "auto") == "daily"
```

- [ ] **Step 2: Run the new test and verify RED**

Run: `PYTHONPATH=src python -m pytest tests/test_sync_tushare_incremental_script.py -q`

Expected: collection or assertion FAIL because `_resolve_fina_indicator_mode` does not exist.

- [ ] **Step 3: Add mode arguments and enable the ordinary endpoint**

```python
def _resolve_fina_indicator_mode(until: str, requested: str) -> str:
    if requested != "auto":
        return requested
    return "weekly" if datetime.strptime(until, "%Y%m%d").weekday() == 4 else "daily"
```

Pass the resolved mode to the `sync` CLI subprocess. Construct `TushareAdapter` with the two new CLI arguments. Set only `datasets.fina_indicator` to `enabled = true`, `credit_tier = 2000`, and document that the ordinary non-empty-`ts_code` endpoint is used; do not change the disabled status of the other statement datasets.

- [ ] **Step 4: Run script/config/CLI tests and verify GREEN**

Run: `PYTHONPATH=src python -m pytest tests/test_sync_tushare_incremental_script.py tests/test_config_models.py tests/test_data_ingest_config.py -q`

Expected: all selected tests PASS.

### Task 4: Historical read-only audit and confirmed-difference repair

**Files:**
- Create: `tests/test_fina_indicator_audit.py`
- Create: `src/alpha_data_local/fina_indicator_audit.py`
- Create: `scripts/audit_fina_indicator_history.py`

**Interfaces:**
- Produces: `compare_fina_indicator_rows(existing, live, max_samples=20) -> FinaIndicatorAuditResult`.
- Produces: script arguments `--raw-db`, `--since`, `--until`, `--output`, and `--apply-confirmed`.

- [ ] **Step 1: Write failing pure comparison tests**

```python
def test_audit_separates_missing_and_changed_rows() -> None:
    existing = [_row("000001.SZ", "20240331", "20240430", roe=10.0)]
    live = [
        _row("000001.SZ", "20240331", "20240430", roe=11.0),
        _row("000002.SZ", "20240331", "20240429", roe=9.0),
    ]
    result = compare_fina_indicator_rows(existing, live)
    assert result.missing_count == 1
    assert result.changed_count == 1
    assert result.confirmed_rows == live
```

- [ ] **Step 2: Run the audit test and verify RED**

Run: `PYTHONPATH=src python -m pytest tests/test_fina_indicator_audit.py -q`

Expected: import FAIL because the audit module does not exist.

- [ ] **Step 3: Implement comparison, JSON report, and opt-in apply**

```python
FUNDAMENTAL_VALUE_FIELDS = (
    "eps", "roe", "roa", "gross_margin", "netprofit_margin",
    "current_ratio", "debt_to_assets", "revenue_ps", "netprofit_yoy",
    "dt_netprofit_yoy", "or_yoy", "q_sales_yoy", "assets_yoy", "equity_yoy",
)

def compare_fina_indicator_rows(existing, live, max_samples=20):
    key = lambda row: (row["ts_code"], row["end_date"], row["ann_date"])
    existing_by_key = {key(row): row for row in existing}
    live_by_key = {key(row): row for row in live}
    missing_keys = sorted(live_by_key.keys() - existing_by_key.keys())
    changed_keys = sorted(
        row_key for row_key in live_by_key.keys() & existing_by_key.keys()
        if tuple(live_by_key[row_key].get(field) for field in FUNDAMENTAL_VALUE_FIELDS)
        != tuple(existing_by_key[row_key].get(field) for field in FUNDAMENTAL_VALUE_FIELDS)
    )
    confirmed_keys = missing_keys + changed_keys
    return FinaIndicatorAuditResult(
        missing_count=len(missing_keys),
        changed_count=len(changed_keys),
        missing_key_samples=missing_keys[:max_samples],
        changed_key_samples=changed_keys[:max_samples],
        confirmed_rows=[live_by_key[row_key] for row_key in confirmed_keys],
    )
```

The script must first fetch and compare without opening the database for write. `--apply-confirmed` may then reopen the selected database and transactionally upsert only `confirmed_rows`; without that flag it is strictly read-only.

- [ ] **Step 4: Run the audit tests and verify GREEN**

Run: `PYTHONPATH=src python -m pytest tests/test_fina_indicator_audit.py -q`

Expected: all tests PASS.

### Task 5: Corrected documentation and focused regression suite

**Files:**
- Modify: `docs/superpowers/specs/2026-07-19-fina-indicator-refresh-design.md`
- Modify: `docs/superpowers/plans/2026-07-19-fina-indicator-refresh.md`

**Interfaces:**
- Consumes: all behavior produced by Tasks 1-4.
- Produces: an auditable record distinguishing the confirmed recent gap from the optional historical audit.

- [ ] **Step 1: Check documentation and source for forbidden or stale paths**

Run: `rg -n "fina_indicator_vip|fina_indicator\([^\n]*ann_date|20240101.*missing" src scripts config docs/superpowers tests`

Expected: no production `fina_indicator_vip` call, no production `fina_indicator(ann_date=...)` call, and no statement that all 2024+ rows are missing.

- [ ] **Step 2: Run focused and full regression tests**

Run: `PYTHONPATH=src python -m pytest tests/test_tushare_adapter_fundamentals.py tests/test_data_ingest_wave4_to_6.py tests/test_sync_tushare_incremental_script.py tests/test_fina_indicator_audit.py -q`

Expected: selected tests PASS.

Run: `PYTHONPATH=src python -m pytest tests -q`

Expected: the full suite passes with zero failures.

- [ ] **Step 3: Commit only the repair files**

```bash
git add docs/superpowers/specs/2026-07-19-fina-indicator-refresh-design.md \
  docs/superpowers/plans/2026-07-19-fina-indicator-refresh.md \
  src/alpha_data_local/data_ingest/adapters/tushare_adapter.py \
  src/alpha_data_local/data_ingest/orchestrator.py src/alpha_data_local/cli.py \
  src/alpha_data_local/fina_indicator_audit.py scripts/sync_tushare_incremental.py \
  scripts/audit_fina_indicator_history.py config/data_sources.toml \
  src/alpha_data_local/data_ingest/templates/data_sources.toml.template \
  tests/test_tushare_adapter_fundamentals.py tests/test_data_ingest_wave4_to_6.py \
  tests/test_sync_tushare_incremental_script.py tests/test_fina_indicator_audit.py
git diff --cached --check
git commit -m "Repair QMT fundamental data refresh"
```

Expected: the commit contains only the listed repair files; unrelated dirty changes remain unstaged.

### Task 6: Live audit, isolated repair, production activation, and cron verification

**Files:**
- Runtime data only: `output/raw.duckdb`, `output/research_source.duckdb`, a temporary DuckDB copy, and an audit JSON under `output/audits/`.
- Read-only verification: current crontab and existing backups under `/extra_ssd`.

**Interfaces:**
- Consumes: ordinary endpoint access from Task 1 and audit/apply path from Task 4.
- Produces: filled `20260425`-to-run-date rows, an older-history audit report, rebuilt research data, and unchanged QMT runtime state.

- [ ] **Step 1: Verify the existing code/database backups and cron entries without printing the token**

Run read-only checks for the backup directory, latest backup timestamps, retention count (`3`), the 02:30 daily backup job, and the unchanged 17:00 preparation command. Redact the `TUSHARE_TOKEN` value from all displayed output.

- [ ] **Step 2: Run a live read-only permission probe**

Call ordinary `pro.disclosure_date(actual_date="20260425")` and ordinary `pro.fina_indicator(ts_code="000001.SZ", start_date="20240101", end_date=<run date>)`; assert both return without using VIP or `ann_date`-only access.

- [ ] **Step 3: Repair a temporary raw database copy first**

Copy `output/raw.duckdb` to an explicit temporary path, run only `fina_indicator` with `--since 20260425`, daily mode, and report start `20240101`, then validate:

```sql
SELECT max(ann_date), max(end_date), count(*), count(DISTINCT ts_code)
FROM pit_fina_indicator;

SELECT count(*) - count(DISTINCT (ts_code, end_date, ann_date))
FROM pit_fina_indicator;
```

Expected: `max(ann_date)` advances beyond `20260424`, duplicate-key count is zero, and existing pre-gap row count does not decrease.

- [ ] **Step 4: Audit 2024 history, then apply only confirmed differences to the temporary copy**

Run the audit without `--apply-confirmed`, inspect counts/samples, then rerun with `--apply-confirmed` only if missing or changed rows are reported. Re-audit and expect zero confirmed differences.

- [ ] **Step 5: Apply the same bounded operations to production and rebuild research data**

Verify no writer currently holds the DuckDB files, rerun the gap repair and any confirmed historical repair against production, then run the existing `build-research-source-db` path. Do not replace QMT files or restart QMT.

- [ ] **Step 6: Verify final data and scheduler behavior**

Check production raw/research maximum dates, key uniqueness, 14-field column presence, sample live/database equality, sync state cursor, cron mode selection, and full pytest results. Record exact row counts and audit report path in the handoff.
