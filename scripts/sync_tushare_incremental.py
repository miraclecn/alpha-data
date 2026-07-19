from __future__ import annotations

import argparse
from datetime import datetime, timedelta
from pathlib import Path
import subprocess
import sys


PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_DB = PROJECT_ROOT / "output" / "raw.duckdb"
REFERENCE_DB = PROJECT_ROOT / "output" / "pit_reference_staging.duckdb"
RESEARCH_DB = PROJECT_ROOT / "output" / "research_source.duckdb"
CONFIG = PROJECT_ROOT / "config" / "data_sources.toml"
NON_EVENT_REFERENCE_TABLES = (
    "index_basic_ref",
    "raw_index_daily",
    "industry_classification_pit",
    "benchmark_membership_pit",
    "benchmark_weight_snapshot_pit",
    "reference_dataset_registry",
)


def main() -> None:
    from alpha_data_local.data_ingest.adapters.tushare_adapter import (
        configure_safe_tushare_request_interval,
    )

    configure_safe_tushare_request_interval()
    args = _parse_args()
    until = args.until or datetime.now().strftime("%Y%m%d")
    fina_indicator_mode = _resolve_fina_indicator_mode(
        until,
        args.fina_indicator_mode,
    )
    temp_reference_db = PROJECT_ROOT / "output" / f".pit_reference_staging_{until}.duckdb"
    temp_reference_db.unlink(missing_ok=True)

    _run_cli(
        "sync",
        "--raw-db", str(RAW_DB),
        "--config", str(CONFIG),
        "--until", until,
        "--fina-indicator-mode", fina_indicator_mode,
    )
    _run_cli("build-reference-staging-db", "--target-db", str(temp_reference_db), "--end-date", until)
    _copy_non_event_reference_tables(temp_reference_db, REFERENCE_DB)
    _refresh_market_events(REFERENCE_DB, until, args.market_event_interval_seconds)
    _run_cli(
        "build-research-source-db",
        "--source-db", str(RAW_DB),
        "--target-db", str(RESEARCH_DB),
        "--supplemental-db", str(REFERENCE_DB),
        "--enable-benchmark-views",
    )
    temp_reference_db.unlink(missing_ok=True)


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Incrementally sync Tushare-backed DuckDB data.")
    parser.add_argument("--until", default="", help="Target end date in YYYYMMDD. Defaults to today.")
    parser.add_argument(
        "--fina-indicator-mode",
        choices=("auto", "daily", "weekly"),
        default="auto",
        help="Use disclosure candidates daily and full-universe reconciliation on Fridays.",
    )
    parser.add_argument(
        "--market-event-interval-seconds",
        type=float,
        default=0.6,
        help="Sleep between paginated market-event Tushare requests.",
    )
    return parser.parse_args()


def _resolve_fina_indicator_mode(until: str, requested: str) -> str:
    if requested != "auto":
        return requested
    return "weekly" if datetime.strptime(until, "%Y%m%d").weekday() == 4 else "daily"


def _run_cli(*args: str) -> None:
    subprocess.run(
        [sys.executable, "-m", "alpha_data_local", *args],
        cwd=PROJECT_ROOT,
        check=True,
    )


def _copy_non_event_reference_tables(source_db: Path, target_db: Path) -> None:
    import duckdb

    target_db.parent.mkdir(parents=True, exist_ok=True)
    conn = duckdb.connect(str(target_db))
    try:
        conn.execute("BEGIN")
        escaped_source = str(source_db).replace("'", "''")
        conn.execute(f"ATTACH '{escaped_source}' AS source_ref")
        for table_name in NON_EVENT_REFERENCE_TABLES:
            conn.execute(
                f"CREATE OR REPLACE TABLE {table_name} AS SELECT * FROM source_ref.{table_name}"
            )
        conn.execute("DETACH source_ref")
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()


def _refresh_market_events(target_db: Path, until: str, interval_seconds: float) -> None:
    import duckdb

    from alpha_data_local.reference_data_staging import (
        MARKET_EVENT_TABLES,
        refresh_tushare_market_event_tables,
    )

    start = _next_market_event_start(target_db)
    if start > until:
        return
    refresh_tushare_market_event_tables(
        target_db=target_db,
        start_date=start,
        end_date=until,
        refresh_mode="append",
        market_event_tables=MARKET_EVENT_TABLES,
        request_interval_seconds=interval_seconds,
        deduplicate_on_append=True,
    )


def _next_market_event_start(target_db: Path) -> str:
    import duckdb

    table_date_columns = {
        "raw_dividend": "ex_date",
        "raw_stk_limit": "trade_date",
        "raw_suspend_d": "trade_date",
        "raw_share_float": "ann_date",
        "raw_repurchase": "ann_date",
    }
    max_dates: list[str] = []
    conn = duckdb.connect(str(target_db), read_only=True)
    try:
        for table_name, date_column in table_date_columns.items():
            exists = conn.execute(
                """
                SELECT count(*)
                FROM information_schema.tables
                WHERE table_schema = 'main' AND table_name = ?
                """,
                [table_name],
            ).fetchone()[0]
            if not exists:
                continue
            value = conn.execute(f"SELECT max({date_column}) FROM {table_name}").fetchone()[0]
            if value:
                max_dates.append(str(value))
    finally:
        conn.close()
    if not max_dates:
        return "20140101"
    last = min(max_dates)
    return (datetime.strptime(last, "%Y%m%d") + timedelta(days=1)).strftime("%Y%m%d")


if __name__ == "__main__":
    main()
