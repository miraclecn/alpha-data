from __future__ import annotations

from math import nan
from datetime import UTC, datetime
from pathlib import Path
import tempfile
from typing import Any

import duckdb

from alpha_data_local.fina_indicator_audit import compare_fina_indicator_rows
from alpha_data_local.data_ingest.schemas import RAW_TABLE_DDL
from scripts.audit_fina_indicator_history import (
    _apply_confirmed_rows,
    _load_existing_rows,
)


def _row(
    ts_code: str,
    end_date: str,
    ann_date: str,
    **values: Any,
) -> dict[str, Any]:
    row = {
        "ts_code": ts_code,
        "end_date": end_date,
        "ann_date": ann_date,
        "eps": 1.0,
        "roe": 10.0,
        "roa": 2.0,
        "gross_margin": 30.0,
        "netprofit_margin": 20.0,
        "current_ratio": 1.5,
        "debt_to_assets": 45.0,
        "revenue_ps": 5.0,
        "netprofit_yoy": 8.0,
        "dt_netprofit_yoy": 7.0,
        "or_yoy": 6.0,
        "q_sales_yoy": 5.0,
        "assets_yoy": 4.0,
        "equity_yoy": 3.0,
    }
    row.update(values)
    return row


def test_audit_separates_missing_and_changed_rows() -> None:
    existing = [_row("000001.SZ", "20240331", "20240430", roe=10.0)]
    live = [
        _row("000001.SZ", "20240331", "20240430", roe=11.0),
        _row("000002.SZ", "20240331", "20240429", roe=9.0),
    ]

    result = compare_fina_indicator_rows(existing, live)

    assert result.missing_count == 1
    assert result.changed_count == 1
    assert result.missing_key_samples == [
        ("000002.SZ", "20240331", "20240429"),
    ]
    assert result.changed_key_samples == [
        ("000001.SZ", "20240331", "20240430"),
    ]
    assert result.confirmed_rows == [live[1], live[0]]


def test_audit_treats_nan_and_none_as_the_same_missing_value() -> None:
    existing = [_row("000001.SZ", "20240331", "20240430", roe=None)]
    live = [_row("000001.SZ", "20240331", "20240430", roe=nan)]

    result = compare_fina_indicator_rows(existing, live)

    assert result.missing_count == 0
    assert result.changed_count == 0
    assert result.confirmed_rows == []


def test_audit_bounds_samples_without_dropping_confirmed_rows() -> None:
    live = [
        _row(f"{index:06d}.SZ", "20240331", "20240430")
        for index in range(3)
    ]

    result = compare_fina_indicator_rows([], live, max_samples=2)

    assert result.missing_count == 3
    assert len(result.missing_key_samples) == 2
    assert len(result.confirmed_rows) == 3


def test_audit_database_helpers_read_range_and_upsert_confirmed_rows() -> None:
    with tempfile.TemporaryDirectory() as td:
        db_path = Path(td) / "raw.duckdb"
        conn = duckdb.connect(str(db_path))
        conn.execute(RAW_TABLE_DDL["fina_indicator"])
        conn.close()

        old_row = _row("000001.SZ", "20231231", "20240430")
        old_row.update({
            "source_table": "test",
            "ingested_at": datetime.now(UTC),
        })
        new_row = _row("000002.SZ", "20240331", "20240429")
        new_row.update({
            "source_table": "test",
            "ingested_at": datetime.now(UTC),
        })
        late_row = _row("000003.SZ", "20240331", "20250115")
        late_row.update({
            "source_table": "test",
            "ingested_at": datetime.now(UTC),
        })

        assert _apply_confirmed_rows(db_path, [old_row, new_row, late_row]) == 3
        rows = _load_existing_rows(db_path, "20240101", "20241231")

    assert [row["ts_code"] for row in rows] == ["000002.SZ"]
