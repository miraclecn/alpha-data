# VPA/ML Consumer Contract

## 1. alpha-data responsibilities

- Build normalized A-share PIT source data.
- Provide `stock_bar_normalized_daily`.
- Provide reference and quality audit artifacts.

## 2. downstream VPA responsibilities

- Build VPA labels and sequence/state logic.
- Build execution constraints and next-session eligibility.

## 3. downstream ML responsibilities

- Build future-return labels, ranking labels, features, model training, and predictions.
- Build portfolio targets, orders, NAV, and backtest metrics.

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
- `prev_close`: `daily_bar_pit.pre_close * daily_bar_pit.adj_factor`
- `volume`: `daily_bar_pit.volume_shares`
- `amount`: `daily_bar_pit.turnover_value_cny`
- `turnover_rate`: `daily_bar_pit.turnover_rate_pct`
- `is_st`: `daily_bar_pit.is_st`
- `is_paused/limit_up/limit_down`: `tradeability_state_daily`
- `industry_code/industry_name`: `industry_classification_pit` PIT join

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

## 7. Quality report interpretation

- `tradeability_official_rows` and `tradeability_ohlc_fallback_rows` split official vs fallback coverage.
- `official_ratio` and `fallback_ratio` measure tradeability surface quality.
- Contract and quality CLI commands should pass before downstream feature/label pipelines run.

## 8. Known limitations

- Industry naming depends on staged PIT data completeness.
- Some tradeability states can still fall back to OHLC-derived heuristics when official rows are absent.
