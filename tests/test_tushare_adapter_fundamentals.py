"""
Tests for TushareAdapter fundamentals (5000-credit datasets).

All tests are fully offline; no real Tushare token is required.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

import pandas as pd
import pytest

import alpha_data_local.data_ingest.adapters.tushare_adapter as tushare_adapter_module
from alpha_data_local.data_ingest.adapters.base import AdapterPermissionError
from alpha_data_local.data_ingest.adapters.tushare_adapter import (
    TushareAdapter,
    configure_safe_tushare_request_interval,
)


# ---------------------------------------------------------------------------
# Fake Tushare client with fundamentals support
# ---------------------------------------------------------------------------


class FakeTushareClient:
    """Fake pro_api returning canned DataFrames for fundamental endpoints."""

    def disclosure_date(self, actual_date: str = "", **kwargs: Any) -> pd.DataFrame:
        return pd.DataFrame([{
            "ts_code": "000001.SZ",
            "actual_date": actual_date,
        }])

    def stock_basic(self, list_status: str = "L", **kwargs: Any) -> pd.DataFrame:
        if list_status != "L":
            return pd.DataFrame(columns=["ts_code"])
        return pd.DataFrame([{"ts_code": "000001.SZ"}])

    def fina_indicator(self, ts_code: str = "", **kwargs: Any) -> pd.DataFrame:
        return pd.DataFrame([{
            "ts_code": "000001.SZ",
            "ann_date": "20240430",
            "end_date": "20231231",
            "eps": 1.5,
            "roe": 12.3,
            "roa": 1.8,
            "gross_margin": 35.0,
            "netprofit_margin": 25.0,
            "current_ratio": 2.1,
            "debt_to_assets": 0.45,
            "revenue_ps": 10.5,
            "netprofit_yoy": 8.0,
            "dt_netprofit_yoy": 7.5,
            "or_yoy": 5.0,
            "q_sales_yoy": 6.0,
            "assets_yoy": 4.0,
            "equity_yoy": 9.0,
        }])

    def income(self, ts_code: str = "", **kwargs: Any) -> pd.DataFrame:
        return pd.DataFrame([{
            "ts_code": "000001.SZ",
            "ann_date": "20240430",
            "f_ann_date": "20240428",
            "end_date": "20231231",
            "report_type": "1",
            "comp_type": "1",
            "total_revenue": 1000000.0,
            "revenue": 950000.0,
            "operate_profit": 200000.0,
            "total_profit": 210000.0,
            "income_tax": 50000.0,
            "n_income": 160000.0,
            "n_income_attr_p": 155000.0,
        }])

    def balancesheet(self, ts_code: str = "", **kwargs: Any) -> pd.DataFrame:
        return pd.DataFrame([{
            "ts_code": "000001.SZ",
            "ann_date": "20240430",
            "f_ann_date": "20240428",
            "end_date": "20231231",
            "report_type": "1",
            "comp_type": "1",
            "total_assets": 5000000.0,
            "total_liab": 2000000.0,
            "total_hldr_eqy_exc_min_int": 2900000.0,
            "total_hldr_eqy_inc_min_int": 3000000.0,
            "money_cap": 300000.0,
            "accounts_receiv": 150000.0,
            "inventories": 80000.0,
        }])

    def cashflow(self, ts_code: str = "", **kwargs: Any) -> pd.DataFrame:
        return pd.DataFrame([{
            "ts_code": "000001.SZ",
            "ann_date": "20240430",
            "f_ann_date": "20240428",
            "end_date": "20231231",
            "report_type": "1",
            "comp_type": "1",
            "net_profit": 160000.0,
            "n_cashflow_act": 180000.0,
            "n_cashflow_inv_act": -50000.0,
            "n_cash_flows_fnc_act": -30000.0,
            "free_cashflow": 130000.0,
        }])

    def forecast(self, **kwargs: Any) -> pd.DataFrame:
        return pd.DataFrame([{
            "ts_code": "000001.SZ",
            "ann_date": "20240115",
            "end_date": "20231231",
            "type": "预增",
            "p_change_min": 10.0,
            "p_change_max": 30.0,
            "net_profit_min": 176000.0,
            "net_profit_max": 208000.0,
            "last_parent_net": 160000.0,
            "first_ann_date": "20240115",
            "summary": "业绩预增",
            "change_reason": "主营业务增长",
            "update_flag": "0",
        }])

    def express(self, ts_code: str = "", **kwargs: Any) -> pd.DataFrame:
        return pd.DataFrame([{
            "ts_code": "000001.SZ",
            "ann_date": "20240128",
            "end_date": "20231231",
            "revenue": 950000.0,
            "operate_profit": 200000.0,
            "total_profit": 210000.0,
            "n_income": 160000.0,
            "total_assets": 5000000.0,
            "total_hldr_eqy_exc_min_int": 2900000.0,
            "diluted_eps": 1.5,
            "diluted_roe": 12.3,
            "yoy_net_profit": 8.0,
            "bps": 10.5,
            "perf_summary": "业绩快报",
            "update_flag": "0",
        }])


class RecordingFinaIndicatorClient(FakeTushareClient):
    def __init__(self) -> None:
        self.disclosure_calls: list[dict[str, Any]] = []
        self.fina_calls: list[dict[str, Any]] = []

    def disclosure_date(self, actual_date: str = "", **kwargs: Any) -> pd.DataFrame:
        self.disclosure_calls.append({"actual_date": actual_date, **kwargs})
        return super().disclosure_date(actual_date=actual_date, **kwargs)

    def fina_indicator(self, ts_code: str = "", **kwargs: Any) -> pd.DataFrame:
        self.fina_calls.append({"ts_code": ts_code, **kwargs})
        rows = []
        for ann_date in ("20260423", "20260424"):
            row = super().fina_indicator(ts_code=ts_code, **kwargs).iloc[0].to_dict()
            row["ann_date"] = ann_date
            rows.append(row)
        return pd.DataFrame(rows)


class CappedBatchClient(FakeTushareClient):
    def __init__(self) -> None:
        self.batch_sizes: list[int] = []

    def disclosure_date(self, actual_date: str = "", **kwargs: Any) -> pd.DataFrame:
        return pd.DataFrame([
            {"ts_code": "000001.SZ", "actual_date": actual_date},
            {"ts_code": "000002.SZ", "actual_date": actual_date},
        ])

    def fina_indicator(self, ts_code: str = "", **kwargs: Any) -> pd.DataFrame:
        codes = ts_code.split(",")
        self.batch_sizes.append(len(codes))
        if len(codes) > 1:
            return pd.DataFrame([
                {
                    "ts_code": codes[index % len(codes)],
                    "ann_date": "20260424",
                    "end_date": f"{2020 + index // 4:04d}{('0331', '0630', '0930', '1231')[index % 4]}",
                }
                for index in range(100)
            ])
        row = super().fina_indicator(ts_code=ts_code, **kwargs).iloc[0].to_dict()
        row["ts_code"] = ts_code
        row["ann_date"] = "20260424"
        return pd.DataFrame([row])


class CappedSingleStockClient(FakeTushareClient):
    def __init__(self) -> None:
        self.windows: list[tuple[str, str]] = []

    def fina_indicator(self, ts_code: str = "", **kwargs: Any) -> pd.DataFrame:
        window = (kwargs["start_date"], kwargs["end_date"])
        self.windows.append(window)
        if window == ("20240101", "20260424"):
            return pd.DataFrame([
                {
                    "ts_code": ts_code,
                    "ann_date": "20260424",
                    "end_date": f"{2020 + index // 4:04d}{('0331', '0630', '0930', '1231')[index % 4]}",
                }
                for index in range(100)
            ])
        row = super().fina_indicator(ts_code=ts_code, **kwargs).iloc[0].to_dict()
        row["ann_date"] = "20260424"
        return pd.DataFrame([row])


@pytest.fixture()
def adapter() -> TushareAdapter:
    return TushareAdapter(_client=FakeTushareClient())


# ---------------------------------------------------------------------------
# supports() tests
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("dataset_id", [
    "fina_indicator", "income", "balancesheet", "cashflow", "forecast", "express",
])
def test_supports_fundamentals(adapter: TushareAdapter, dataset_id: str) -> None:
    assert adapter.supports(dataset_id) is True


# ---------------------------------------------------------------------------
# fina_indicator — source_table and column coverage
# ---------------------------------------------------------------------------


def test_fina_indicator_source_table(adapter: TushareAdapter) -> None:
    rows = list(adapter.fetch("fina_indicator", since=None, until="20240430", full=True))
    assert len(rows) == 1
    row = rows[0]
    assert row["source_table"] == "tushare.fina_indicator"
    assert isinstance(row["ingested_at"], datetime)


def test_fina_indicator_columns(adapter: TushareAdapter) -> None:
    rows = list(adapter.fetch("fina_indicator", since=None, until="20240430", full=True))
    row = rows[0]
    expected_cols = (
        "ts_code", "ann_date", "end_date", "eps", "roe", "roa",
        "gross_margin", "netprofit_margin", "current_ratio", "debt_to_assets",
        "revenue_ps", "netprofit_yoy", "dt_netprofit_yoy", "or_yoy",
        "q_sales_yoy", "assets_yoy", "equity_yoy",
    )
    for col in expected_cols:
        assert col in row, f"Missing column: {col}"
    assert row["ts_code"] == "000001.SZ"
    assert row["end_date"] == "20231231"


def test_fina_indicator_daily_uses_disclosures_and_non_empty_codes() -> None:
    client = RecordingFinaIndicatorClient()
    adapter = TushareAdapter(_client=client, fina_indicator_mode="daily")

    rows = list(
        adapter.fetch(
            "fina_indicator",
            since="20260423",
            until="20260424",
            full=False,
        )
    )

    assert {row["ann_date"] for row in rows} == {"20260423", "20260424"}
    assert client.disclosure_calls == [
        {"actual_date": "20260423"},
        {"actual_date": "20260424"},
    ]
    assert len(client.fina_calls) == 1
    assert all(call["ts_code"] for call in client.fina_calls)
    assert all("ann_date" not in call for call in client.fina_calls)
    assert all("start_date" in call and "end_date" in call for call in client.fina_calls)


def test_fina_indicator_splits_a_capped_stock_batch() -> None:
    client = CappedBatchClient()
    rows = list(
        TushareAdapter(_client=client).fetch(
            "fina_indicator",
            since="20260424",
            until="20260424",
            full=False,
        )
    )

    assert len(rows) == 2
    assert client.batch_sizes == [2, 1, 1]


def test_fina_indicator_splits_a_capped_single_stock_date_window() -> None:
    client = CappedSingleStockClient()
    rows = list(
        TushareAdapter(
            _client=client,
            fina_indicator_report_since="20240101",
        ).fetch(
            "fina_indicator",
            since="20260424",
            until="20260424",
            full=False,
        )
    )

    assert len(rows) == 1
    assert client.windows[0] == ("20240101", "20260424")
    assert len(client.windows) == 3


def test_configures_a_safe_default_below_200_calls_per_minute(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("TUSHARE_REQUEST_INTERVAL_SECONDS", raising=False)

    configure_safe_tushare_request_interval()

    assert float(tushare_adapter_module.os.environ["TUSHARE_REQUEST_INTERVAL_SECONDS"]) >= 0.35


def test_preserves_a_slower_explicit_tushare_interval(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TUSHARE_REQUEST_INTERVAL_SECONDS", "0.50")

    configure_safe_tushare_request_interval()

    assert tushare_adapter_module.os.environ["TUSHARE_REQUEST_INTERVAL_SECONDS"] == "0.50"


# ---------------------------------------------------------------------------
# income, balancesheet, cashflow, forecast, express — basic smoke
# ---------------------------------------------------------------------------


def test_income_fetch(adapter: TushareAdapter) -> None:
    rows = list(adapter.fetch("income", since=None, until="20231231", full=True))
    assert len(rows) == 1
    row = rows[0]
    assert row["source_table"] == "tushare.income"
    assert isinstance(row["ingested_at"], datetime)
    for col in ("ts_code", "ann_date", "f_ann_date", "end_date", "report_type",
                "comp_type", "total_revenue", "revenue", "operate_profit",
                "total_profit", "income_tax", "n_income", "n_income_attr_p"):
        assert col in row, f"Missing column: {col}"


def test_balancesheet_fetch(adapter: TushareAdapter) -> None:
    rows = list(adapter.fetch("balancesheet", since=None, until="20231231", full=True))
    assert len(rows) == 1
    row = rows[0]
    assert row["source_table"] == "tushare.balancesheet"
    assert isinstance(row["ingested_at"], datetime)
    for col in ("ts_code", "ann_date", "f_ann_date", "end_date", "report_type",
                "comp_type", "total_assets", "total_liab",
                "total_hldr_eqy_exc_min_int", "total_hldr_eqy_inc_min_int",
                "money_cap", "accounts_receiv", "inventories"):
        assert col in row, f"Missing column: {col}"


def test_cashflow_fetch(adapter: TushareAdapter) -> None:
    rows = list(adapter.fetch("cashflow", since=None, until="20231231", full=True))
    assert len(rows) == 1
    row = rows[0]
    assert row["source_table"] == "tushare.cashflow"
    assert isinstance(row["ingested_at"], datetime)
    for col in ("ts_code", "ann_date", "f_ann_date", "end_date", "report_type",
                "comp_type", "net_profit", "n_cashflow_act",
                "n_cashflow_inv_act", "n_cash_flows_fnc_act", "free_cashflow"):
        assert col in row, f"Missing column: {col}"


def test_forecast_fetch(adapter: TushareAdapter) -> None:
    rows = list(adapter.fetch("forecast", since=None, until="20231231", full=True))
    assert len(rows) == 1
    row = rows[0]
    assert row["source_table"] == "tushare.forecast"
    assert isinstance(row["ingested_at"], datetime)
    for col in ("ts_code", "ann_date", "end_date", "type", "p_change_min",
                "p_change_max", "net_profit_min", "net_profit_max",
                "last_parent_net", "first_ann_date", "summary", "change_reason"):
        assert col in row, f"Missing column: {col}"


def test_express_fetch(adapter: TushareAdapter) -> None:
    rows = list(adapter.fetch("express", since=None, until="20231231", full=True))
    assert len(rows) == 1
    row = rows[0]
    assert row["source_table"] == "tushare.express"
    assert isinstance(row["ingested_at"], datetime)
    for col in ("ts_code", "ann_date", "end_date", "revenue", "operate_profit",
                "total_profit", "n_income", "total_assets",
                "total_hldr_eqy_exc_min_int", "diluted_eps", "diluted_roe",
                "yoy_net_profit"):
        assert col in row, f"Missing column: {col}"


# ---------------------------------------------------------------------------
# Permission error wraps to AdapterPermissionError for fundamentals
# ---------------------------------------------------------------------------


class _PermissionClient:
    def disclosure_date(self, **kwargs: Any) -> pd.DataFrame:
        return pd.DataFrame([{"ts_code": "000001.SZ"}])

    def fina_indicator(self, **kwargs: Any) -> pd.DataFrame:
        raise Exception("permission denied 40203")

    def income(self, **kwargs: Any) -> pd.DataFrame:
        raise Exception("抱歉，您没有访问权限，错误代码：40203")

    def balancesheet(self, **kwargs: Any) -> pd.DataFrame:
        raise Exception("permission denied")

    def cashflow(self, **kwargs: Any) -> pd.DataFrame:
        raise Exception("permission 403")

    def forecast(self, **kwargs: Any) -> pd.DataFrame:
        raise Exception("40 permission error")

    def express(self, **kwargs: Any) -> pd.DataFrame:
        raise Exception("permission denied 5000 credits required")


@pytest.mark.parametrize("dataset_id", [
    "fina_indicator", "income", "balancesheet", "cashflow", "forecast", "express",
])
def test_permission_error_wraps_for_fundamentals(dataset_id: str) -> None:
    adapter = TushareAdapter(_client=_PermissionClient())
    with pytest.raises(AdapterPermissionError):
        list(adapter.fetch(dataset_id, since=None, until="20231231", full=True))
