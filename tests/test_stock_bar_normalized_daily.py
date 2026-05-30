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
            self.assertAlmostEqual(row[4], 17.952)
            self.assertAlmostEqual(row[5], 14.688)
            tradeability_row = conn.execute(
                """
                SELECT up_limit, down_limit
                FROM tradeability_state_daily
                WHERE security_id='000001.SZ' AND trade_date='20240103'
                """
            ).fetchone()
            self.assertEqual(tradeability_row, (11.22, 9.18))
            conn.close()

    def test_normalized_view_standardizes_missing_industry_rows(self) -> None:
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
            null_industry_codes = conn.execute(
                """
                SELECT count(*)
                FROM stock_bar_normalized_daily
                WHERE industry_code IS NULL
                """
            ).fetchone()[0]
            bar_count = conn.execute(
                """
                SELECT count(*)
                FROM stock_bar_normalized_daily
                WHERE code='920001.BJ' AND trade_date='20240110'
                """
            ).fetchone()[0]
            self.assertEqual(row, ("UNKNOWN", "UNKNOWN"))
            self.assertEqual(null_industry_codes, 0)
            self.assertEqual(bar_count, 1)
            conn.close()

    def test_normalized_view_falls_back_industry_name_to_code(self) -> None:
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
                SELECT industry_code, industry_name
                FROM stock_bar_normalized_daily
                WHERE code='000001.SZ' AND trade_date='20240103'
                """
            ).fetchone()
            self.assertEqual(row, ("bank", "bank"))
            conn.close()

    def test_normalized_view_uses_one_canonical_industry_level_per_bar(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            source_db = root / "raw.duckdb"
            supplemental_db = root / "supplemental.duckdb"
            target_db = root / "research_source.duckdb"
            create_research_source_fixture(source_db, supplemental_db)

            conn = duckdb.connect(str(supplemental_db))
            conn.execute("ALTER TABLE industry_classification_pit ADD COLUMN industry_name VARCHAR")
            conn.execute("DELETE FROM industry_classification_pit WHERE security_id='000001.SZ'")
            conn.execute(
                """
                INSERT INTO industry_classification_pit (
                    security_id,
                    industry_schema,
                    industry_code,
                    industry_name,
                    effective_at,
                    removed_at
                ) VALUES
                ('000001.SZ', 'sw2021_l1', '801780.SI', '银行', '20200101', NULL),
                ('000001.SZ', 'sw2021_l2', '801783.SI', '股份制银行', '20200101', NULL),
                ('000001.SZ', 'sw2021_l3', '857831.SI', '股份制银行III', '20200101', NULL)
                """
            )
            conn.close()

            build_research_source_db(source_db, target_db, supplemental_db)

            conn = duckdb.connect(str(target_db), read_only=True)
            try:
                counts = conn.execute(
                    """
                    SELECT count(*), count(DISTINCT code || ':' || trade_date)
                    FROM stock_bar_normalized_daily
                    WHERE code='000001.SZ'
                      AND trade_date BETWEEN '20240102' AND '20240103'
                    """
                ).fetchone()
                industry_row = conn.execute(
                    """
                    SELECT industry_code, industry_name
                    FROM stock_bar_normalized_daily
                    WHERE code='000001.SZ' AND trade_date='20240102'
                    """
                ).fetchone()
            finally:
                conn.close()

            self.assertEqual(counts, (2, 2))
            self.assertEqual(industry_row, ("801780.SI", "银行"))
