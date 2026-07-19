# Fina Indicator Refresh Design

## Goal

Repair the missing recent `fina_indicator` history and keep the 14 QMT fundamental inputs current with the ordinary Tushare endpoint available to the existing 2000-credit account, without interrupting QMT or requiring `fina_indicator_vip`.

## Verified Constraints

- Ordinary `pro.fina_indicator` requires a non-empty `ts_code`.
- The current account accepts comma-separated stock codes with `start_date` and `end_date`.
- `ann_date` alone is not a valid ordinary-endpoint query for this account.
- The endpoint silently caps a response at 100 rows. A 50-stock request that returned 100 rows returned 244 rows when split into 10-stock requests.
- Fundamental values normally remain stable until a new report or correction is published.
- The 17:00 data job must finish before the 17:30 project database refresh and must not write to the QMT process or its account state.

## Considered Approaches

1. **Daily full-market refresh.** Simple and robust, but spends hundreds of calls every trading day when almost no companies changed.
2. **Daily disclosure candidates only.** Efficient, but a delayed disclosure record, correction, or transient API failure can leave a permanent gap.
3. **Daily disclosure candidates plus weekly reconciliation.** Daily work stays small, while a weekly bounded full-market scan repairs missed or revised reports. This is the selected approach.

## Data Flow

### One-time repair before activation

1. Read the stock universe from `stock_basic_ref` and supplement it with current Tushare listed/paused/delisted stock codes so existing historical coverage is not narrowed.
2. Repair the confirmed announcement gap from `20260425` through the run date. Use disclosure candidates for that interval, fetch a sufficiently wide report-period window for those candidates, and emit only rows whose `ann_date` falls inside the confirmed gap.
3. Start with at most 10 stock codes per request. If a response contains 100 rows, recursively split the stock-code batch. If a single-stock request reaches 100 rows, split the report-period window.
4. Upsert rows by `(ts_code, end_date, ann_date)` into `pit_fina_indicator`; reruns must be idempotent.
5. Rebuild `research_source.duckdb` only after the raw repair succeeds.
6. Compare pre/post coverage, maximum announcement/report dates, distinct stock counts, duplicate keys, and null rates for the 14 QMT fields before enabling scheduled refresh.

### Historical integrity audit

1. Treat `20240101` through `20260424` as an audit range, not as a presumed missing range.
2. Fetch the live ordinary-endpoint keys with the adaptive batching rules and compare them with the existing database without writing during the audit phase.
3. Report missing keys and changed values separately, with counts and bounded samples.
4. Apply only differences confirmed by the audit; do not replace or re-download intact historical rows.

### Daily incremental refresh

1. Run inside the existing 17:00 preparation job.
2. Query `disclosure_date(actual_date=...)` for a rolling seven-calendar-day overlap ending on the run date.
3. Deduplicate disclosed `ts_code` values and fetch only those securities through ordinary `fina_indicator`.
4. Use report-period lookback from `20240101` only while repairing the confirmed `20260425` announcement gap, and a bounded 550-day lookback for scheduled incremental runs.
5. Filter emitted rows to the requested announcement-date overlap and upsert them idempotently.
6. Advance a successful scan cursor to the run date even when no company disclosed a report, while retaining the seven-day overlap on the next run.

### Weekly reconciliation

1. Once per week, scan the full stock universe over the latest 550 report-period days.
2. Apply the same adaptive batching and 100-row split rule.
3. Upsert any missing or corrected rows and rebuild the research database through the same production preparation path.

## Components

- `tushare_adapter.py`: candidate discovery, stock-universe loading, adaptive ordinary-endpoint batching, incremental filtering, and row normalization.
- `orchestrator.py`: announcement-scan cursor and seven-day overlap semantics, including zero-row successful runs.
- `schemas.py`: `ann_date` remains the incremental axis; `(ts_code, end_date, ann_date)` remains the storage key.
- `sync_tushare_incremental.py`: invoke daily incremental refresh and select the weekly reconciliation mode without changing QMT execution.
- `data_sources.toml` and its template: enable `fina_indicator` at the verified 2000-credit tier; do not enable VIP behavior.

## Failure Handling and Safety

- Permission, schema, and API failures fail the data job; they must not advance the scan cursor.
- A 100-row response is treated as potentially truncated and is never accepted without splitting.
- Empty disclosure days are successful and advance the scan cursor.
- API writes occur only in the data databases. QMT files, processes, orders, and account state are out of scope.
- The one-time repair runs against a temporary database copy first. Production replacement occurs only after coverage checks pass and an existing backup is verified.
- Existing unrelated working-tree changes must not be overwritten or included in focused commits.

## Test Strategy

- Offline adapter tests prove non-empty `ts_code`, disclosure-candidate selection, seven-day overlap filtering, adaptive splitting at 100 rows, single-stock date splitting, and idempotent row shape.
- Orchestrator tests prove a successful zero-row announcement scan advances the cursor and a failed scan does not.
- Script tests prove daily mode is the default and weekly mode is selected only on the configured weekday.
- A live read-only probe with the cron token validates ordinary endpoint access before any production write.
- The repaired database must have no duplicate fundamental keys and must contain recent rows for known sample stocks that are present in the live API.

## Acceptance Criteria

- The wrong `fina_indicator(ann_date=...)` path is removed.
- No `fina_indicator_vip` call is introduced.
- The one-time repair fills announcements from `20260425` through the run date without accepting capped batches.
- Rows before `20260425` are changed only when the historical audit proves a missing key or value difference.
- Daily and weekly refreshes are bounded, repeatable, and logged.
- The 14 QMT fundamental fields are refreshed in `pit_fina_indicator` and propagated to `research_source.duckdb` before the 17:30 downstream job.
- QMT execution remains untouched.
