from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

import duckdb

from alpha_data_local.market_data_bootstrap import build_research_source_db
from tests.fixtures.research_source_fixture import create_research_source_fixture


class StockBarNormalizedDailyTest(unittest.TestCase):
    def test_normalized_view_exists_and_prev_close_matches_rule(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            source_db = root / "raw.duckdb"
            supplemental_db = root / "supplemental.duckdb"
            target_db = root / "research_source.duckdb"
            create_research_source_fixture(source_db, supplemental_db)
            build_research_source_db(source_db, target_db, supplemental_db)

            conn = duckdb.connect(str(target_db), read_only=True)
            row = conn.execute(
                """
                SELECT prev_close, code, trade_date, is_paused, limit_up, limit_down
                FROM stock_bar_normalized_daily
                WHERE code='000001.SZ' AND trade_date='20240103'
                """
            ).fetchone()
            self.assertAlmostEqual(row[0], 16.32)
            self.assertEqual(row[1], "000001.SZ")
            self.assertEqual(row[2], "20240103")
            self.assertFalse(row[3])
            self.assertAlmostEqual(row[4], 11.22)
            self.assertAlmostEqual(row[5], 9.18)
            conn.close()

    def test_normalized_view_handles_missing_industry_rows(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            source_db = root / "raw.duckdb"
            supplemental_db = root / "supplemental.duckdb"
            target_db = root / "research_source.duckdb"
            create_research_source_fixture(source_db, supplemental_db)

            conn = duckdb.connect(str(supplemental_db))
            conn.execute("DELETE FROM industry_classification_pit WHERE security_id='920001.BJ'")
            conn.close()

            build_research_source_db(source_db, target_db, supplemental_db)
            conn = duckdb.connect(str(target_db), read_only=True)
            row = conn.execute(
                """
                SELECT industry_code, industry_name
                FROM stock_bar_normalized_daily
                WHERE code='920001.BJ' AND trade_date='20240110'
                """
            ).fetchone()
            self.assertEqual(row, (None, None))
            conn.close()

