from __future__ import annotations

from alpha_data_local.cli import _parse_args as parse_cli_args
from scripts.sync_tushare_incremental import _resolve_fina_indicator_mode


def test_auto_mode_uses_weekly_reconciliation_on_friday() -> None:
    assert _resolve_fina_indicator_mode("20260717", "auto") == "weekly"


def test_auto_mode_uses_daily_refresh_on_other_weekdays() -> None:
    assert _resolve_fina_indicator_mode("20260716", "auto") == "daily"


def test_explicit_mode_is_preserved() -> None:
    assert _resolve_fina_indicator_mode("20260717", "daily") == "daily"
    assert _resolve_fina_indicator_mode("20260716", "weekly") == "weekly"


def test_sync_cli_accepts_fina_indicator_fetch_options() -> None:
    args = parse_cli_args([
        "sync",
        "--fina-indicator-mode",
        "weekly",
        "--fina-indicator-report-since",
        "20240101",
    ])

    assert args.fina_indicator_mode == "weekly"
    assert args.fina_indicator_report_since == "20240101"
