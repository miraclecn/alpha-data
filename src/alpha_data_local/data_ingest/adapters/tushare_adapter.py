"""
TushareAdapter — primary data source adapter for A-share price and reference datasets.

Wraps the Tushare pro_api to yield rows conforming to RAW_TABLE_DDL schemas.
"""

from __future__ import annotations

import logging
import os
import time
from datetime import UTC, datetime, timedelta
from numbers import Real
from typing import Any, Iterator, Sequence

from alpha_data_local.data_ingest.adapters.base import (
    AdapterPermissionError,
    AdapterSchemaMismatchError,
)
from alpha_data_local.data_ingest.schemas import DATASET_PRIMARY_KEYS
from alpha_data_local.reference_data_staging import (
    _build_tushare_client,
    load_tushare_token,
)

logger = logging.getLogger(__name__)

# Indices fetched for index_daily
_DEFAULT_INDEX_CODES = [
    "000001.SH",  # Shanghai Composite
    "000300.SH",  # CSI 300
    "000905.SH",  # CSI 500
    "000852.SH",  # CSI 1000
    "399001.SZ",  # Shenzhen Component
    "399006.SZ",  # ChiNext
]

# Datasets supported by this adapter
_SUPPORTED = frozenset({
    "stock_basic",
    "trade_cal",
    "namechange",
    "daily",
    "daily_basic",
    "adj_factor",
    "daily_qfq",
    "suspend_d",
    "stk_limit",
    "moneyflow",
    "margin_detail",
    "top_list",
    "index_daily",
    "index_weight",
    "index_member_all",
    # 5000-credit fundamentals
    "fina_indicator",
    "income",
    "balancesheet",
    "cashflow",
    "forecast",
    "express",
})

# Fields expected in the RAW_TABLE_DDL schema for each dataset (minus ingested_at/source_table)
_SCHEMA_FIELDS: dict[str, tuple[str, ...]] = {
    "stock_basic":   ("ts_code", "symbol", "name", "area", "industry", "list_date", "delist_date", "is_hs"),
    "trade_cal":     ("exchange", "cal_date", "is_open", "pretrade_date"),
    "namechange":    ("ts_code", "name", "start_date", "end_date", "ann_date", "change_reason"),
    "daily":         ("ts_code", "trade_date", "open", "high", "low", "close", "pre_close", "change", "pct_chg", "vol", "amount"),
    "daily_basic":   ("ts_code", "trade_date", "close", "turnover_rate", "turnover_rate_f", "volume_ratio", "pe", "pe_ttm", "pb", "ps", "ps_ttm", "dv_ratio", "dv_ttm", "total_share", "float_share", "free_share", "total_mv", "circ_mv"),
    "adj_factor":    ("ts_code", "trade_date", "adj_factor"),
    "daily_qfq":     ("ts_code", "trade_date", "open", "high", "low", "close", "pre_close", "change", "pct_chg", "vol", "amount"),
    "suspend_d":     ("ts_code", "trade_date", "suspend_timing", "suspend_type"),
    "stk_limit":     ("trade_date", "ts_code", "up_limit", "down_limit", "pre_close"),
    "moneyflow":     ("ts_code", "trade_date", "buy_sm_vol", "buy_sm_amount", "sell_sm_vol", "sell_sm_amount", "buy_md_vol", "buy_md_amount", "sell_md_vol", "sell_md_amount", "buy_lg_vol", "buy_lg_amount", "sell_lg_vol", "sell_lg_amount", "buy_elg_vol", "buy_elg_amount", "sell_elg_vol", "sell_elg_amount", "net_mf_vol", "net_mf_amount"),
    "margin_detail": ("trade_date", "ts_code", "rzye", "rqye", "rzmre", "rqyl", "rzche", "rqchl", "rqmcl", "rzrqye"),
    "top_list":      ("trade_date", "ts_code", "name", "close", "pct_change", "turnover_rate", "amount", "l_sell", "l_buy", "l_amount", "net_amount", "net_rate", "amount_rate", "float_values", "reason"),
    "index_daily":   ("ts_code", "trade_date", "close", "open", "high", "low", "pre_close", "change", "pct_chg", "vol", "amount"),
    "index_weight":  ("index_code", "con_code", "trade_date", "weight"),
    "index_member_all": ("l1_code", "l1_name", "l2_code", "l2_name", "l3_code", "l3_name", "ts_code", "name", "in_date", "out_date", "is_new"),
    # 5000-credit fundamentals
    "fina_indicator": ("ts_code", "ann_date", "end_date", "eps", "roe", "roa", "gross_margin", "netprofit_margin", "current_ratio", "debt_to_assets", "revenue_ps", "netprofit_yoy", "dt_netprofit_yoy", "or_yoy", "q_sales_yoy", "assets_yoy", "equity_yoy"),
    "income":        ("ts_code", "ann_date", "f_ann_date", "end_date", "report_type", "comp_type", "total_revenue", "revenue", "operate_profit", "total_profit", "income_tax", "n_income", "n_income_attr_p"),
    "balancesheet":  ("ts_code", "ann_date", "f_ann_date", "end_date", "report_type", "comp_type", "total_assets", "total_liab", "total_hldr_eqy_exc_min_int", "total_hldr_eqy_inc_min_int", "money_cap", "accounts_receiv", "inventories"),
    "cashflow":      ("ts_code", "ann_date", "f_ann_date", "end_date", "report_type", "comp_type", "net_profit", "n_cashflow_act", "n_cashflow_inv_act", "n_cash_flows_fnc_act", "free_cashflow"),
    "forecast":      ("ts_code", "ann_date", "end_date", "type", "p_change_min", "p_change_max", "net_profit_min", "net_profit_max", "last_parent_net", "first_ann_date", "summary", "change_reason", "update_flag"),
    "express":       ("ts_code", "ann_date", "end_date", "revenue", "operate_profit", "total_profit", "n_income", "total_assets", "total_hldr_eqy_exc_min_int", "diluted_eps", "diluted_roe", "yoy_net_profit", "bps", "perf_summary", "update_flag"),
}

_LAST_TUSHARE_CALL_AT = 0.0
_FINA_INDICATOR_BATCH_SIZE = 10
_FINA_INDICATOR_ROW_CAP = 100
_FINA_INDICATOR_LOOKBACK_DAYS = 550
_SAFE_TUSHARE_REQUEST_INTERVAL_SECONDS = "0.35"


def _check_primary_keys(dataset_id: str, row: dict[str, Any]) -> None:
    """Raise AdapterSchemaMismatchError if any primary key is missing from the row."""
    for pk in DATASET_PRIMARY_KEYS[dataset_id]:
        if pk not in row:
            raise AdapterSchemaMismatchError(
                f"Dataset '{dataset_id}': primary key column '{pk}' missing from response"
            )


def _df_to_rows(df: Any, dataset_id: str, source_table: str) -> list[dict[str, Any]]:
    """Convert a DataFrame to a list of dicts, filling missing schema fields with None.

    Raises AdapterSchemaMismatchError if any primary key column is absent.
    """
    if df is None or df.empty:
        return []
    if hasattr(df, "drop_duplicates"):
        df = df.drop_duplicates()

    ingested_at = datetime.now(UTC)
    expected_fields = _SCHEMA_FIELDS.get(dataset_id, ())
    primary_keys = DATASET_PRIMARY_KEYS.get(dataset_id, ())
    df_cols = set(df.columns)

    # Check primary keys present in the DataFrame before iterating
    for pk in primary_keys:
        if pk not in df_cols:
            raise AdapterSchemaMismatchError(
                f"Dataset '{dataset_id}': primary key column '{pk}' missing from response"
            )

    rows = []
    for record in df.to_dict("records"):
        row: dict[str, Any] = {}
        for field in expected_fields:
            row[field] = record.get(field)
        row["source_table"] = source_table
        row["ingested_at"] = ingested_at
        rows.append(row)
    return rows


def _call_api(func: Any, *args: Any, **kwargs: Any) -> Any:
    """Call a Tushare API function, translating permission errors."""
    _throttle_tushare_call()
    try:
        return func(*args, **kwargs)
    except Exception as exc:
        msg = str(exc)
        if "permission" in msg.lower() or any(code in msg for code in ("40", "403", "401")):
            raise AdapterPermissionError(msg) from exc
        raise


def _throttle_tushare_call() -> None:
    interval_text = os.getenv("TUSHARE_REQUEST_INTERVAL_SECONDS", "").strip()
    if not interval_text:
        return
    try:
        interval_seconds = float(interval_text)
    except ValueError:
        return
    if interval_seconds <= 0.0:
        return
    global _LAST_TUSHARE_CALL_AT
    now = time.monotonic()
    wait_seconds = interval_seconds - (now - _LAST_TUSHARE_CALL_AT)
    if wait_seconds > 0.0:
        time.sleep(wait_seconds)
    _LAST_TUSHARE_CALL_AT = time.monotonic()


def configure_safe_tushare_request_interval() -> None:
    """Set a conservative default below the 200-calls-per-minute limit."""
    os.environ.setdefault(
        "TUSHARE_REQUEST_INTERVAL_SECONDS",
        _SAFE_TUSHARE_REQUEST_INTERVAL_SECONDS,
    )


def _iter_calendar_dates(since: str | None, until: str | None) -> Iterator[str]:
    if since is None:
        return
    end = until or datetime.now(UTC).strftime("%Y%m%d")
    current = datetime.strptime(since, "%Y%m%d").date()
    final = datetime.strptime(end, "%Y%m%d").date()
    while current <= final:
        yield current.strftime("%Y%m%d")
        current += timedelta(days=1)


def _iter_quarter_periods(since: str | None, until: str | None) -> Iterator[str]:
    if since is None:
        return
    end = until or datetime.now(UTC).strftime("%Y%m%d")
    start_year = int(since[:4])
    end_year = int(end[:4])
    for year in range(start_year, end_year + 1):
        for suffix in ("0331", "0630", "0930", "1231"):
            period = f"{year}{suffix}"
            if since <= period <= end:
                yield period


def _iter_month_windows(since: str | None, until: str | None) -> Iterator[tuple[str, str]]:
    if since is None:
        return
    end = until or datetime.now(UTC).strftime("%Y%m%d")
    current = datetime.strptime(since, "%Y%m%d").date().replace(day=1)
    final = datetime.strptime(end, "%Y%m%d").date()
    while current <= final:
        next_month = (
            current.replace(year=current.year + 1, month=1, day=1)
            if current.month == 12
            else current.replace(month=current.month + 1, day=1)
        )
        window_start = max(current.strftime("%Y%m%d"), since)
        window_end = min((next_month - timedelta(days=1)).strftime("%Y%m%d"), end)
        yield window_start, window_end
        current = next_month


def _iter_half_month_windows(since: str | None, until: str | None) -> Iterator[tuple[str, str]]:
    """Yield month-bounded half-month windows to keep Tushare offsets small."""
    for month_start, month_end in _iter_month_windows(since, until):
        start_date = datetime.strptime(month_start, "%Y%m%d").date()
        end_date = datetime.strptime(month_end, "%Y%m%d").date()
        first_end = min(start_date.replace(day=15), end_date)
        if start_date <= first_end:
            yield start_date.strftime("%Y%m%d"), first_end.strftime("%Y%m%d")

        second_start = max(start_date.replace(day=16), start_date)
        if second_start <= end_date:
            yield second_start.strftime("%Y%m%d"), end_date.strftime("%Y%m%d")


def _fetch_paginated_date_range(
    func: Any,
    *,
    since: str | None,
    until: str | None,
    source_table: str,
    dataset_id: str,
    page_size: int = 6000,
) -> Iterator[dict[str, Any]]:
    if since is None:
        df = _call_api(func, start_date=since, end_date=until)
        yield from _df_to_rows(df, dataset_id, source_table)
        return

    for start_date, end_date in _iter_half_month_windows(since, until):
        offset = 0
        while True:
            df = _call_api(
                func,
                start_date=start_date,
                end_date=end_date,
                offset=offset,
                limit=page_size,
            )
            rows = _df_to_rows(df, dataset_id, source_table)
            if not rows:
                break
            yield from rows
            if len(rows) < page_size:
                break
            offset += len(rows)


def _iter_tushare_open_dates(
    pro: Any,
    *,
    since: str | None,
    until: str | None,
) -> Iterator[str]:
    if since is None:
        return
    try:
        df = _call_api(pro.trade_cal, start_date=since, end_date=until)
    except Exception as exc:
        logger.warning("trade_cal unavailable for open-date filter; falling back to calendar dates: %s", exc)
        yield from _iter_calendar_dates(since, until)
        return
    if df is None or df.empty or "cal_date" not in df.columns:
        yield from _iter_calendar_dates(since, until)
        return
    rows = df.to_dict("records")
    for record in rows:
        is_open = record.get("is_open")
        if is_open in (1, "1", True):
            cal_date = record.get("cal_date")
            if cal_date:
                yield str(cal_date)


def _fina_indicator_disclosure_candidates(
    pro: Any,
    *,
    since: str,
    until: str,
) -> list[str]:
    """Return deduplicated stock codes with actual disclosures in the scan window."""
    candidates: set[str] = set()
    for actual_date in _iter_calendar_dates(since, until):
        frame = _call_api(pro.disclosure_date, actual_date=actual_date)
        if frame is None or frame.empty:
            continue
        if "ts_code" not in frame.columns:
            raise AdapterSchemaMismatchError(
                "Dataset 'fina_indicator': disclosure_date response is missing ts_code"
            )
        candidates.update(str(value) for value in frame["ts_code"].dropna() if value)
    return sorted(candidates)


def _fina_indicator_stock_universe(pro: Any) -> list[str]:
    """Return listed, paused, and delisted stock codes for reconciliation."""
    codes: set[str] = set()
    for list_status in ("L", "P", "D"):
        frame = _call_api(
            pro.stock_basic,
            list_status=list_status,
            fields="ts_code",
        )
        if frame is None or frame.empty:
            continue
        if "ts_code" not in frame.columns:
            raise AdapterSchemaMismatchError(
                "Dataset 'fina_indicator': stock_basic response is missing ts_code"
            )
        codes.update(str(value) for value in frame["ts_code"].dropna() if value)
    return sorted(codes)


def _fetch_fina_indicator_frames(
    pro: Any,
    *,
    ts_codes: Sequence[str],
    start_date: str,
    end_date: str,
    row_cap: int = _FINA_INDICATOR_ROW_CAP,
) -> Iterator[Any]:
    """Fetch an ordinary fina_indicator batch without accepting capped results."""
    if not ts_codes:
        return
    frame = _call_api(
        pro.fina_indicator,
        ts_code=",".join(ts_codes),
        start_date=start_date,
        end_date=end_date,
    )
    if frame is None or frame.empty:
        return
    if len(frame) < row_cap:
        yield frame
        return

    if len(ts_codes) > 1:
        midpoint = len(ts_codes) // 2
        yield from _fetch_fina_indicator_frames(
            pro,
            ts_codes=ts_codes[:midpoint],
            start_date=start_date,
            end_date=end_date,
            row_cap=row_cap,
        )
        yield from _fetch_fina_indicator_frames(
            pro,
            ts_codes=ts_codes[midpoint:],
            start_date=start_date,
            end_date=end_date,
            row_cap=row_cap,
        )
        return

    if start_date == end_date:
        raise AdapterSchemaMismatchError(
            "Dataset 'fina_indicator': response remains capped for one stock and one date"
        )

    start_value = datetime.strptime(start_date, "%Y%m%d").date()
    end_value = datetime.strptime(end_date, "%Y%m%d").date()
    midpoint = start_value + (end_value - start_value) // 2
    right_start = midpoint + timedelta(days=1)
    yield from _fetch_fina_indicator_frames(
        pro,
        ts_codes=ts_codes,
        start_date=start_date,
        end_date=midpoint.strftime("%Y%m%d"),
        row_cap=row_cap,
    )
    yield from _fetch_fina_indicator_frames(
        pro,
        ts_codes=ts_codes,
        start_date=right_start.strftime("%Y%m%d"),
        end_date=end_date,
        row_cap=row_cap,
    )


def _adjust_price(value: Any, factor: float | None) -> float | None:
    if value is None or factor is None:
        return None
    if not isinstance(value, Real):
        return value
    return float(value) * factor


def _fetch_by_trade_date_or_range(
    func: Any,
    *,
    since: str | None,
    until: str | None,
    source_table: str,
    dataset_id: str,
    **range_kwargs: Any,
) -> Iterator[dict[str, Any]]:
    if since is not None:
        for trade_date in _iter_calendar_dates(since, until):
            df = _call_api(func, trade_date=trade_date)
            yield from _df_to_rows(df, dataset_id, source_table)
        return

    df = _call_api(func, **range_kwargs)
    yield from _df_to_rows(df, dataset_id, source_table)


class TushareAdapter:
    """DataSourceAdapter wrapping the Tushare pro_api for price and reference data."""

    name = "tushare"

    def __init__(
        self,
        token: str | None = None,
        *,
        _client: Any | None = None,
        fina_indicator_mode: str = "daily",
        fina_indicator_report_since: str | None = None,
    ) -> None:
        if fina_indicator_mode not in {"daily", "weekly"}:
            raise ValueError(
                "fina_indicator_mode must be either 'daily' or 'weekly'"
            )
        self._fina_indicator_mode = fina_indicator_mode
        self._fina_indicator_report_since = fina_indicator_report_since
        if _client is not None:
            self._pro = _client
        else:
            tok = load_tushare_token(token)
            self._pro = _build_tushare_client(tok)

    # ------------------------------------------------------------------
    # Protocol methods
    # ------------------------------------------------------------------

    def supports(self, dataset_id: str) -> bool:
        return dataset_id in _SUPPORTED

    def fetch(
        self,
        dataset_id: str,
        *,
        since: str | None,
        until: str | None,
        full: bool,
    ) -> Iterator[dict[str, Any]]:
        """Yield rows conforming to RAW_TABLE_DDL[dataset_id]."""
        handler = _FETCH_HANDLERS.get(dataset_id)
        if handler is None:
            raise ValueError(f"TushareAdapter does not support dataset_id={dataset_id!r}")
        yield from handler(self, since=since, until=until, full=full)

    # ------------------------------------------------------------------
    # Per-dataset fetch handlers
    # ------------------------------------------------------------------

    def _fetch_stock_basic(self, *, since: str | None, until: str | None, full: bool) -> Iterator[dict[str, Any]]:
        df = _call_api(
            self._pro.stock_basic,
            fields="ts_code,symbol,name,area,industry,list_date,delist_date,is_hs",
        )
        yield from _df_to_rows(df, "stock_basic", "tushare.stock_basic")

    def _fetch_trade_cal(self, *, since: str | None, until: str | None, full: bool) -> Iterator[dict[str, Any]]:
        df = _call_api(
            self._pro.trade_cal,
            start_date=since,
            end_date=until,
        )
        yield from _df_to_rows(df, "trade_cal", "tushare.trade_cal")

    def _fetch_namechange(self, *, since: str | None, until: str | None, full: bool) -> Iterator[dict[str, Any]]:
        df = _call_api(self._pro.namechange)
        yield from _df_to_rows(df, "namechange", "tushare.namechange")

    def _fetch_daily(self, *, since: str | None, until: str | None, full: bool) -> Iterator[dict[str, Any]]:
        yield from _fetch_by_trade_date_or_range(
            self._pro.daily,
            since=since,
            until=until,
            source_table="tushare.daily",
            dataset_id="daily",
            start_date=since,
            end_date=until,
        )

    def _fetch_daily_basic(self, *, since: str | None, until: str | None, full: bool) -> Iterator[dict[str, Any]]:
        yield from _fetch_by_trade_date_or_range(
            self._pro.daily_basic,
            since=since,
            until=until,
            source_table="tushare.daily_basic",
            dataset_id="daily_basic",
            ts_code="",
            start_date=since,
            end_date=until,
        )

    def _fetch_adj_factor(self, *, since: str | None, until: str | None, full: bool) -> Iterator[dict[str, Any]]:
        yield from _fetch_by_trade_date_or_range(
            self._pro.adj_factor,
            since=since,
            until=until,
            source_table="tushare.adj_factor",
            dataset_id="adj_factor",
            start_date=since,
            end_date=until,
        )

    def _fetch_daily_qfq(self, *, since: str | None, until: str | None, full: bool) -> Iterator[dict[str, Any]]:
        ingested_at = datetime.now(UTC)
        source_table = "tushare.daily_adj_factor_qfq"
        primary_keys = DATASET_PRIMARY_KEYS["daily_qfq"]
        expected_fields = _SCHEMA_FIELDS["daily_qfq"]

        daily_records: list[dict[str, Any]] = []
        adj_by_key: dict[tuple[str, str], float] = {}
        latest_adj_by_code: dict[str, tuple[str, float]] = {}

        for trade_date in _iter_calendar_dates(since, until):
            daily_df = _call_api(self._pro.daily, trade_date=trade_date)
            adj_df = _call_api(self._pro.adj_factor, trade_date=trade_date)

            if adj_df is not None and not adj_df.empty:
                for record in adj_df.to_dict("records"):
                    ts_code = record.get("ts_code")
                    adj_factor = record.get("adj_factor")
                    factor_date = record.get("trade_date")
                    if not ts_code or not factor_date or not isinstance(adj_factor, Real):
                        continue
                    factor_value = float(adj_factor)
                    adj_by_key[(ts_code, factor_date)] = factor_value
                    current_latest = latest_adj_by_code.get(ts_code)
                    if current_latest is None or factor_date > current_latest[0]:
                        latest_adj_by_code[ts_code] = (factor_date, factor_value)

            if daily_df is not None and not daily_df.empty:
                daily_records.extend(daily_df.to_dict("records"))

        if not daily_records:
            return

        for record in daily_records:
            for pk in primary_keys:
                if pk not in record:
                    raise AdapterSchemaMismatchError(
                        f"Dataset 'daily_qfq': primary key column '{pk}' missing from response"
                    )
            ts_code = record.get("ts_code")
            trade_date = record.get("trade_date")
            adj_factor = adj_by_key.get((ts_code, trade_date))
            latest = latest_adj_by_code.get(ts_code)
            price_factor = (
                adj_factor / latest[1]
                if adj_factor is not None and latest is not None and latest[1] != 0
                else None
            )

            row: dict[str, Any] = {}
            for field in expected_fields:
                row[field] = (
                    _adjust_price(record.get(field), price_factor)
                    if field in {"open", "high", "low", "close", "pre_close", "change"}
                    else record.get(field)
                )
            row["source_table"] = source_table
            row["ingested_at"] = ingested_at
            yield row

    def _fetch_suspend_d(self, *, since: str | None, until: str | None, full: bool) -> Iterator[dict[str, Any]]:
        df = _call_api(
            self._pro.suspend_d,
            start_date=since,
            end_date=until,
        )
        yield from _df_to_rows(df, "suspend_d", "tushare.suspend_d")

    def _fetch_stk_limit(self, *, since: str | None, until: str | None, full: bool) -> Iterator[dict[str, Any]]:
        yield from _fetch_by_trade_date_or_range(
            self._pro.stk_limit,
            since=since,
            until=until,
            source_table="tushare.stk_limit",
            dataset_id="stk_limit",
            start_date=since,
            end_date=until,
        )

    def _fetch_moneyflow(self, *, since: str | None, until: str | None, full: bool) -> Iterator[dict[str, Any]]:
        yield from _fetch_paginated_date_range(
            self._pro.moneyflow,
            since=since,
            until=until,
            source_table="tushare.moneyflow",
            dataset_id="moneyflow",
        )

    def _fetch_margin_detail(self, *, since: str | None, until: str | None, full: bool) -> Iterator[dict[str, Any]]:
        yield from _fetch_paginated_date_range(
            self._pro.margin_detail,
            since=since,
            until=until,
            source_table="tushare.margin_detail",
            dataset_id="margin_detail",
        )

    def _fetch_top_list(self, *, since: str | None, until: str | None, full: bool) -> Iterator[dict[str, Any]]:
        if since is not None:
            for trade_date in _iter_tushare_open_dates(self._pro, since=since, until=until):
                df = _call_api(self._pro.top_list, trade_date=trade_date)
                yield from _df_to_rows(df, "top_list", "tushare.top_list")
            return
        df = _call_api(self._pro.top_list, trade_date=until)
        yield from _df_to_rows(df, "top_list", "tushare.top_list")

    def _fetch_index_daily(self, *, since: str | None, until: str | None, full: bool) -> Iterator[dict[str, Any]]:
        ingested_at = datetime.now(UTC)
        source_table = "tushare.index_daily"
        primary_keys = DATASET_PRIMARY_KEYS["index_daily"]
        expected_fields = _SCHEMA_FIELDS["index_daily"]

        for index_code in _DEFAULT_INDEX_CODES:
            try:
                df = _call_api(
                    self._pro.index_daily,
                    ts_code=index_code,
                    start_date=since,
                    end_date=until,
                )
            except AdapterPermissionError:
                raise
            except Exception as exc:
                logger.warning("index_daily: skipping %s due to error: %s", index_code, exc)
                continue

            if df is None or df.empty:
                continue

            df_cols = set(df.columns)
            for pk in primary_keys:
                if pk not in df_cols:
                    raise AdapterSchemaMismatchError(
                        f"Dataset 'index_daily': primary key column '{pk}' missing from response"
                    )

            for record in df.to_dict("records"):
                row: dict[str, Any] = {}
                for field in expected_fields:
                    row[field] = record.get(field)
                row["source_table"] = source_table
                row["ingested_at"] = ingested_at
                yield row

    def _fetch_index_weight(self, *, since: str | None, until: str | None, full: bool) -> Iterator[dict[str, Any]]:
        # Handled by existing reference_data_staging; orchestrator calls build_tushare_reference_db directly.
        return iter([])

    def _fetch_index_member_all(self, *, since: str | None, until: str | None, full: bool) -> Iterator[dict[str, Any]]:
        # Handled by existing reference_data_staging; orchestrator calls build_tushare_reference_db directly.
        return iter([])

    # ------------------------------------------------------------------
    # 5000-credit fundamental handlers (period_end axis)
    # ------------------------------------------------------------------

    def _fetch_fina_indicator(self, *, since: str | None, until: str | None, full: bool) -> Iterator[dict[str, Any]]:
        scan_until = until or datetime.now(UTC).strftime("%Y%m%d")
        scan_since = since or scan_until
        if self._fina_indicator_mode == "weekly":
            ts_codes = _fina_indicator_stock_universe(self._pro)
        else:
            ts_codes = _fina_indicator_disclosure_candidates(
                self._pro,
                since=scan_since,
                until=scan_until,
            )
        if not ts_codes:
            return

        report_since = self._fina_indicator_report_since
        if report_since is None:
            report_until_date = datetime.strptime(scan_until, "%Y%m%d").date()
            report_since = (
                report_until_date - timedelta(days=_FINA_INDICATOR_LOOKBACK_DAYS)
            ).strftime("%Y%m%d")

        rows_by_key: dict[tuple[str, str, str], dict[str, Any]] = {}
        for offset in range(0, len(ts_codes), _FINA_INDICATOR_BATCH_SIZE):
            batch = ts_codes[offset:offset + _FINA_INDICATOR_BATCH_SIZE]
            for frame in _fetch_fina_indicator_frames(
                self._pro,
                ts_codes=batch,
                start_date=report_since,
                end_date=scan_until,
            ):
                for row in _df_to_rows(
                    frame,
                    "fina_indicator",
                    "tushare.fina_indicator",
                ):
                    ann_date = row.get("ann_date")
                    if (
                        self._fina_indicator_mode == "daily"
                        and not (ann_date and scan_since <= str(ann_date) <= scan_until)
                    ):
                        continue
                    key = (
                        str(row["ts_code"]),
                        str(row["end_date"]),
                        str(row["ann_date"]),
                    )
                    rows_by_key[key] = row

        for key in sorted(rows_by_key):
            yield rows_by_key[key]

    def _fetch_income(self, *, since: str | None, until: str | None, full: bool) -> Iterator[dict[str, Any]]:
        df = _call_api(
            self._pro.income,
            ts_code="",
            period=until,
        )
        yield from _df_to_rows(df, "income", "tushare.income")

    def _fetch_balancesheet(self, *, since: str | None, until: str | None, full: bool) -> Iterator[dict[str, Any]]:
        df = _call_api(
            self._pro.balancesheet,
            ts_code="",
            period=until,
        )
        yield from _df_to_rows(df, "balancesheet", "tushare.balancesheet")

    def _fetch_cashflow(self, *, since: str | None, until: str | None, full: bool) -> Iterator[dict[str, Any]]:
        df = _call_api(
            self._pro.cashflow,
            ts_code="",
            period=until,
        )
        yield from _df_to_rows(df, "cashflow", "tushare.cashflow")

    def _fetch_forecast(self, *, since: str | None, until: str | None, full: bool) -> Iterator[dict[str, Any]]:
        if since is not None:
            for ann_date in _iter_calendar_dates(since, until):
                df = _call_api(self._pro.forecast, ann_date=ann_date)
                yield from _df_to_rows(df, "forecast", "tushare.forecast")
            return
        df = _call_api(self._pro.forecast, ann_date=until)
        yield from _df_to_rows(df, "forecast", "tushare.forecast")

    def _fetch_express(self, *, since: str | None, until: str | None, full: bool) -> Iterator[dict[str, Any]]:
        if since is not None:
            for period in _iter_quarter_periods(since, until):
                df = _call_api(self._pro.express, period=period)
                yield from _df_to_rows(df, "express", "tushare.express")
            return
        df = _call_api(self._pro.express, period=until)
        yield from _df_to_rows(df, "express", "tushare.express")


# Dispatch table mapping dataset_id → bound method name
_FETCH_HANDLERS: dict[str, Any] = {
    "stock_basic":      TushareAdapter._fetch_stock_basic,
    "trade_cal":        TushareAdapter._fetch_trade_cal,
    "namechange":       TushareAdapter._fetch_namechange,
    "daily":            TushareAdapter._fetch_daily,
    "daily_basic":      TushareAdapter._fetch_daily_basic,
    "adj_factor":       TushareAdapter._fetch_adj_factor,
    "daily_qfq":        TushareAdapter._fetch_daily_qfq,
    "suspend_d":        TushareAdapter._fetch_suspend_d,
    "stk_limit":        TushareAdapter._fetch_stk_limit,
    "moneyflow":        TushareAdapter._fetch_moneyflow,
    "margin_detail":    TushareAdapter._fetch_margin_detail,
    "top_list":         TushareAdapter._fetch_top_list,
    "index_daily":      TushareAdapter._fetch_index_daily,
    "index_weight":     TushareAdapter._fetch_index_weight,
    "index_member_all": TushareAdapter._fetch_index_member_all,
    # 5000-credit fundamentals
    "fina_indicator":   TushareAdapter._fetch_fina_indicator,
    "income":           TushareAdapter._fetch_income,
    "balancesheet":     TushareAdapter._fetch_balancesheet,
    "cashflow":         TushareAdapter._fetch_cashflow,
    "forecast":         TushareAdapter._fetch_forecast,
    "express":          TushareAdapter._fetch_express,
}
