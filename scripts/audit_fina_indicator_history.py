from __future__ import annotations

import argparse
from datetime import datetime
import json
from pathlib import Path
from typing import Any

from alpha_data_local.data_ingest.adapters.tushare_adapter import (
    TushareAdapter,
    configure_safe_tushare_request_interval,
)
from alpha_data_local.data_ingest.orchestrator import _write_dataset
from alpha_data_local.fina_indicator_audit import (
    FUNDAMENTAL_VALUE_FIELDS,
    compare_fina_indicator_rows,
)


PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_RAW_DB = PROJECT_ROOT / "output" / "raw.duckdb"


def _load_existing_rows(
    raw_db: Path,
    since: str,
    until: str,
) -> list[dict[str, Any]]:
    import duckdb

    columns = (
        "ts_code",
        "ann_date",
        "end_date",
        *FUNDAMENTAL_VALUE_FIELDS,
    )
    conn = duckdb.connect(str(raw_db), read_only=True)
    try:
        cursor = conn.execute(
            f"""
            SELECT {', '.join(columns)}
            FROM pit_fina_indicator
            WHERE end_date BETWEEN ? AND ?
              AND ann_date <= ?
            ORDER BY ts_code, end_date, ann_date
            """,
            [since, until, until],
        )
        return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]
    finally:
        conn.close()


def _apply_confirmed_rows(
    raw_db: Path,
    rows: list[dict[str, Any]],
) -> int:
    if not rows:
        return 0

    import duckdb

    conn = duckdb.connect(str(raw_db))
    try:
        conn.execute("BEGIN")
        written = _write_dataset(conn, "fina_indicator", rows)
        conn.execute("COMMIT")
        return written
    except Exception:
        conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Compare ordinary Tushare fina_indicator rows with local history; "
            "write only when --apply-confirmed is explicit."
        )
    )
    parser.add_argument("--raw-db", type=Path, default=DEFAULT_RAW_DB)
    parser.add_argument("--since", default="20240101")
    parser.add_argument("--until", default="20260424")
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="JSON audit path; defaults under output/audits/.",
    )
    parser.add_argument("--apply-confirmed", action="store_true")
    return parser.parse_args()


def main() -> None:
    configure_safe_tushare_request_interval()
    args = _parse_args()
    output_path = args.output or (
        PROJECT_ROOT
        / "output"
        / "audits"
        / f"fina_indicator_history_{args.since}_{args.until}.json"
    )

    existing_rows = _load_existing_rows(args.raw_db, args.since, args.until)
    adapter = TushareAdapter(
        fina_indicator_mode="weekly",
        fina_indicator_report_since=args.since,
    )
    live_rows = [
        row
        for row in adapter.fetch(
            "fina_indicator",
            since=args.since,
            until=args.until,
            full=True,
        )
        if row.get("ann_date") and str(row["ann_date"]) <= args.until
    ]
    result = compare_fina_indicator_rows(existing_rows, live_rows)
    applied_count = 0
    if args.apply_confirmed:
        applied_count = _apply_confirmed_rows(args.raw_db, result.confirmed_rows)

    report = {
        "generated_at": datetime.now().astimezone().isoformat(),
        "raw_db": str(args.raw_db.resolve()),
        "report_period_since": args.since,
        "report_period_until": args.until,
        "apply_confirmed": args.apply_confirmed,
        "applied_count": applied_count,
        **result.report_dict(),
    }
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(
        json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True),
        encoding="utf-8",
    )
    print(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
