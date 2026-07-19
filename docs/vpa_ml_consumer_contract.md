# VPA/ML Consumer Contract

## 1. alpha-data responsibilities

- Build normalized A-share PIT source data.
- Provide `stock_bar_normalized_daily`.
- Provide reference, `data_quality_usability_flags`, and quality audit artifacts.
- Preserve raw and normalized market data even when a row has a quality issue.
- Optionally provide v2 benchmark helper views for downstream relative-return labels.

## 2. downstream VPA responsibilities

- Build VPA labels and sequence/state logic.
- Build execution constraints and next-session eligibility.

## 3. downstream ML responsibilities

- Build future-return labels, ranking labels, features, model training, and predictions.
- Build portfolio targets, orders, NAV, and backtest metrics.
- Own all three-model semantics: Absolute Ranker labels/scores, Active Ranker labels/scores,
  Risk Model labels/probabilities, final trade scores, and model artifacts.
- Treat alpha-data industry fields as metadata for label/portfolio constraints, not as
  direct model features unless a downstream legacy path explicitly opts into that behavior.

## 4. `stock_bar_normalized_daily` schema

- `trade_date`
- `code`
- `open`
- `high`
- `low`
- `close`
- `prev_close`
- `volume`
- `amount`
- `turnover_rate`
- `is_st`
- `is_paused`
- `limit_up`
- `limit_down`
- `industry_code`
- `industry_name`

## 5. PIT mapping

- `trade_date`: `daily_bar_pit.trade_date`
- `code`: `daily_bar_pit.security_id`
- `open/high/low/close`: adjusted OHLC from `daily_bar_pit`
- `prev_close`: previous normalized `close` for the same `code`; the first available bar falls back to same-basis source `pre_close`
- `volume`: `daily_bar_pit.volume_shares`
- `amount`: `daily_bar_pit.turnover_value_cny`
- `turnover_rate`: `daily_bar_pit.turnover_rate_pct`
- `is_st`: `daily_bar_pit.is_st`
- `is_paused`: `tradeability_state_daily`; true only for a full-day no-trade suspension represented in the normalized bar. Resume records and intraday suspension windows do not make this field true.
- `limit_up/limit_down`: official tradeability limits normalized to the same price basis as `open/high/low/close/prev_close`; unadjusted rows multiply limits by `daily_bar_pit.adj_factor`, while `qfq_fallback` rows keep the fallback price basis
- `industry_code/industry_name`: `industry_classification_pit` PIT join. When `industry_code` exists and `industry_name` is unavailable, `industry_name` falls back to `industry_code`. When no PIT industry classification matches, both fields are standardized to `UNKNOWN`.

## 6. Fields intentionally not provided by alpha-data

- `adv20_amount`
- `next_trade_date`
- `next_open`
- `next_limit_up`
- `next_limit_down`
- `next_is_paused`
- `can_buy_next_open`
- `can_sell_next_open`
- `future_ret`
- `future_score`
- `rank_label`
- `predictions`
- `portfolio targets`
- `orders`
- `NAV`
- `absolute_label`
- `active_label`
- `risk_prob`
- `trade_score`

## 6a. Optional v2 benchmark helper views

Benchmark views are additive and disabled unless the research-source build is run with
benchmark support enabled. They do not change `stock_bar_normalized_daily`, do not produce
per-stock future-return labels, and do not make alpha-data responsible for downstream ML
label construction.

`market_benchmark_daily` columns:

- `trade_date`
- `horizon_d`
- `label_base`
- `market_ret`
- `sample_count`

`industry_benchmark_daily` columns:

- `trade_date`
- `industry_code`
- `horizon_d`
- `label_base`
- `industry_ret`
- `peer_count`

`industry_code='UNKNOWN'` is not emitted as a real industry benchmark. UNKNOWN remains a
valid normalized-bar attribution value and a downstream portfolio-exposure concern.
Downstream ML may join these views to construct `market_excess_ret`,
`industry_excess_ret`, `active_score`, and `active_label`, but those derived labels remain
downstream-owned.

## 7. Quality report interpretation

- `tradeability_official_rows` and `tradeability_ohlc_fallback_rows` split official vs fallback coverage.
- `official_ratio` and `fallback_ratio` measure tradeability surface quality.
- `missing_limit_count` counts rows where limit-up or limit-down data is missing.
- `unresolved_adj_factor_jump_count` counts quarantined adjustment-factor jumps.
- `medium_issue_count` and `high_issue_count` summarize issue severity.
- Contract and quality CLI commands should pass or be explicitly waived before downstream feature/label pipelines run.

## 8. Downstream issue handling

`stock_bar_normalized_daily` keeps canonical normalized bars intact. Alpha-data does not physically delete rows for `MISSING_LIMIT`, `MISSING_INDUSTRY_CODE`, or `UNRESOLVED_ADJ_FACTOR_JUMP`; downstream systems must read `data_quality_usability_flags` and filter or restrict samples according to the fields below.

| issue_type | severity | VPA | ML feature | ML label | backtest | execution |
|---|---|---|---|---|---|---|
| `MISSING_INDUSTRY_CODE` | `LOW` | allowed | allowed | allowed | allowed | allowed |
| `MISSING_LIMIT` | `MEDIUM` | allowed | allowed | allowed | blocked | restricted |
| `INCOMPLETE_TRADING_DATE` | `HIGH` | blocked | blocked | blocked | blocked | restricted |
| `UNRESOLVED_ADJ_FACTOR_JUMP` | `HIGH` | blocked | blocked | blocked | blocked | restricted |

`MISSING_INDUSTRY_CODE` means alpha-data could not map the bar to a PIT industry classification and emitted `industry_code='UNKNOWN'` and `industry_name='UNKNOWN'`. This does not make price data unusable: downstream VPA can keep UNKNOWN single-stock analysis, and VPA-ML can keep UNKNOWN training samples. Portfolio construction should handle UNKNOWN industry exposure conservatively, but alpha-data does not implement portfolio constraints.

`MISSING_LIMIT` means the row can still be used for VPA and ML feature/label construction because OHLCV and returns are not necessarily polluted. Backtests and live execution must treat it conservatively. When downstream systems derive `can_buy_next_open` or `can_sell_next_open`, missing `next_limit_up` or `next_limit_down` must make the corresponding trade capability `false`.

`INCOMPLETE_TRADING_DATE` means a trading date has far fewer bars than both adjacent trading dates. Downstream daily universes should exclude the affected date until the raw source is resynced, because cross-sectional ranks, labels, and backtests would be biased by missing securities.

`UNRESOLVED_ADJ_FACTOR_JUMP` defaults to quarantine because unexplained adjustment-factor jumps can pollute adjusted prices, returns, VPA labels, future-return labels, and backtests. Alpha-data publishes `affected_start` and `affected_end`; downstream VPA, ML feature, ML label, and backtest pipelines should exclude samples for that code where the sample date falls inside the affected window.

For benchmark calculations, `benchmark_exclusion_flags` can be materialized from
`data_quality_usability_flags`. It expands code/date issue windows where
`usable_for_ml_label=false`; `MISSING_LIMIT` and `MISSING_INDUSTRY_CODE` remain available
for feature/label construction under the rules above.

## 9. Known limitations

- Industry naming depends on staged PIT data completeness.
- `industry_name` is optional; reports should fall back to `industry_code` when names are unavailable.
- `UNKNOWN` industry classification is an attribution and portfolio-exposure limitation, not a price-quality quarantine.
- Some tradeability states can still fall back to OHLC-derived heuristics when official rows are absent.
- `data_quality_usability_flags` is a source-data contract, not a strategy signal.
- Alpha-data does not generate VPA labels, future-return labels, predictions, portfolios, orders, positions, or NAV.
- Optional benchmark helper views are v2 compatibility surfaces; older consumers can ignore
  them and still satisfy the main normalized-bar contract.
