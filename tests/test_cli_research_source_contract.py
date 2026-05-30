from __future__ import annotations

import subprocess
import tempfile
import unittest
from pathlib import Path

import duckdb

from alpha_data_local.market_data_bootstrap import build_research_source_db
from tests.fixtures.research_source_fixture import create_research_source_fixture


class CliResearchSourceContractTest(unittest.TestCase):
    def test_cli_contract_check_valid_fixture_exits_zero(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            source_db = root / "raw.duckdb"
            supplemental_db = root / "supplemental.duckdb"
            target_db = root / "research_source.duckdb"
            create_research_source_fixture(source_db, supplemental_db)
            build_research_source_db(source_db, target_db, supplemental_db)

            result = subprocess.run(
                [
                    "python3",
                    "-m",
                    "alpha_data_local",
                    "check-research-source-contract",
                    "--db",
                    str(target_db),
                ],
                cwd=Path(__file__).resolve().parents[1],
                env={"PYTHONPATH": "src"},
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(result.returncode, 0, msg=result.stderr)

    def test_cli_contract_check_missing_view_exits_non_zero(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = Path(temp_dir) / "missing.duckdb"
            conn = duckdb.connect(str(db_path))
            conn.execute("CREATE TABLE daily_bar_pit (x INT)")
            conn.execute("CREATE TABLE tradeability_state_daily (x INT)")
            conn.close()
            result = subprocess.run(
                [
                    "python3",
                    "-m",
                    "alpha_data_local",
                    "check-research-source-contract",
                    "--db",
                    str(db_path),
                ],
                cwd=Path(__file__).resolve().parents[1],
                env={"PYTHONPATH": "src"},
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertNotEqual(result.returncode, 0)

