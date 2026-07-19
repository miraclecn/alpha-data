"""Pure comparison helpers for point-in-time financial indicator audits."""

from __future__ import annotations

from dataclasses import dataclass
from math import isnan
from numbers import Real
from typing import Any, Iterable


FUNDAMENTAL_VALUE_FIELDS = (
    "eps",
    "roe",
    "roa",
    "gross_margin",
    "netprofit_margin",
    "current_ratio",
    "debt_to_assets",
    "revenue_ps",
    "netprofit_yoy",
    "dt_netprofit_yoy",
    "or_yoy",
    "q_sales_yoy",
    "assets_yoy",
    "equity_yoy",
)

FinaIndicatorKey = tuple[str, str, str]


@dataclass(frozen=True)
class FinaIndicatorAuditResult:
    existing_count: int
    live_count: int
    missing_count: int
    changed_count: int
    missing_key_samples: list[FinaIndicatorKey]
    changed_key_samples: list[FinaIndicatorKey]
    confirmed_rows: list[dict[str, Any]]

    def report_dict(self) -> dict[str, Any]:
        return {
            "existing_count": self.existing_count,
            "live_count": self.live_count,
            "missing_count": self.missing_count,
            "changed_count": self.changed_count,
            "confirmed_count": len(self.confirmed_rows),
            "missing_key_samples": self.missing_key_samples,
            "changed_key_samples": self.changed_key_samples,
        }


def _row_key(row: dict[str, Any]) -> FinaIndicatorKey:
    return (
        str(row["ts_code"]),
        str(row["end_date"]),
        str(row["ann_date"]),
    )


def _comparable_value(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, Real):
        try:
            if isnan(value):
                return None
        except TypeError:
            pass
    return value


def _value_signature(row: dict[str, Any]) -> tuple[Any, ...]:
    return tuple(
        _comparable_value(row.get(field))
        for field in FUNDAMENTAL_VALUE_FIELDS
    )


def compare_fina_indicator_rows(
    existing: Iterable[dict[str, Any]],
    live: Iterable[dict[str, Any]],
    *,
    max_samples: int = 20,
) -> FinaIndicatorAuditResult:
    """Compare live ordinary-endpoint rows with stored PIT rows by key and values."""
    existing_by_key = {_row_key(row): row for row in existing}
    live_by_key = {_row_key(row): row for row in live}
    missing_keys = sorted(live_by_key.keys() - existing_by_key.keys())
    changed_keys = sorted(
        row_key
        for row_key in live_by_key.keys() & existing_by_key.keys()
        if _value_signature(live_by_key[row_key])
        != _value_signature(existing_by_key[row_key])
    )
    confirmed_keys = missing_keys + changed_keys
    return FinaIndicatorAuditResult(
        existing_count=len(existing_by_key),
        live_count=len(live_by_key),
        missing_count=len(missing_keys),
        changed_count=len(changed_keys),
        missing_key_samples=missing_keys[:max_samples],
        changed_key_samples=changed_keys[:max_samples],
        confirmed_rows=[live_by_key[row_key] for row_key in confirmed_keys],
    )
