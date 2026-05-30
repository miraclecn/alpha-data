from __future__ import annotations

import subprocess
import tempfile
import unittest
from pathlib import Path

import duckdb

from alpha_data_local.market_data_bootstrap import build_research_source_db
from tests.fixtures.research_source_fixture import create_research_source_fixture


class ExportNormalizedBarsTest(unittest.TestCase):
    def test_export_normalized_bars_parquet_readback(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            source_db = root / "raw.duckdb"
            supplemental_db = root / "supplemental.duckdb"
            target_db = root / "research_source.duckdb"
            export_dir = root / "exports"
            create_research_source_fixture(source_db, supplemental_db)
            build_research_source_db(source_db, target_db, supplemental_db)

            result = subprocess.run(
                [
                    "python3",
                    "-m",
                    "alpha_data_local",
                    "export-normalized-bars",
                    "--db",
                    str(target_db),
                    "--output-dir",
                    str(export_dir),
                    "--format",
                    "parquet",
                ],
                cwd=Path(__file__).resolve().parents[1],
                env={"PYTHONPATH": "src"},
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(result.returncode, 0, msg=result.stderr)
            parquet_file = export_dir / "stock_bar_normalized_daily.parquet"
            self.assertTrue(parquet_file.exists())
            conn = duckdb.connect()
            row = conn.execute(
                "SELECT code, trade_date FROM read_parquet(?) ORDER BY code, trade_date LIMIT 1",
                [str(parquet_file)],
            ).fetchone()
            conn.close()
            self.assertIsNotNone(row)

