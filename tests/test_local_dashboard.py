from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import duckdb


def _make_demo_db(path: Path) -> None:
    conn = duckdb.connect(str(path))
    try:
        conn.execute("CREATE TABLE raw_daily_basic (ts_code VARCHAR, trade_date VARCHAR)")
        conn.execute("INSERT INTO raw_daily_basic VALUES ('000001.SZ', '20260105')")
        conn.execute(
            "CREATE TABLE daily_bar_pit (security_id VARCHAR, trade_date VARCHAR, close DOUBLE)"
        )
        conn.execute("INSERT INTO daily_bar_pit VALUES ('000001.SZ', '20260105', 12.34)")
    finally:
        conn.close()


def test_summarize_duckdb_reports_local_tables(tmp_path: Path) -> None:
    db_path = tmp_path / "research_source.duckdb"
    _make_demo_db(db_path)

    from alpha_data_local.db_summary import summarize_duckdb

    summary = summarize_duckdb(db_path)

    assert summary["exists"] is True
    assert summary["table_count"] == 2
    tables = {table["name"]: table for table in summary["tables"]}
    assert tables["raw_daily_basic"]["row_count"] == 1
    assert tables["raw_daily_basic"]["layer"] == "raw"
    assert tables["daily_bar_pit"]["layer"] == "research"


def test_cli_inspect_db_outputs_summary_json(tmp_path: Path) -> None:
    db_path = tmp_path / "raw.duckdb"
    _make_demo_db(db_path)

    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "alpha_data_local",
            "inspect-db",
            "--db",
            str(db_path),
        ],
        check=True,
        capture_output=True,
        text=True,
    )

    payload = json.loads(result.stdout)
    assert payload["database_path"] == str(db_path)
    assert {table["name"] for table in payload["tables"]} == {
        "raw_daily_basic",
        "daily_bar_pit",
    }


def test_cli_export_dashboard_writes_standalone_html(tmp_path: Path) -> None:
    db_path = tmp_path / "research_source.duckdb"
    output_path = tmp_path / "dashboard.html"
    _make_demo_db(db_path)

    subprocess.run(
        [
            sys.executable,
            "-m",
            "alpha_data_local",
            "export-dashboard",
            "--db",
            str(db_path),
            "--out",
            str(output_path),
        ],
        check=True,
        capture_output=True,
        text=True,
    )

    html = output_path.read_text(encoding="utf-8")
    assert "Alpha Data Local" in html
    assert "raw_daily_basic" in html
    assert "daily_bar_pit" in html
