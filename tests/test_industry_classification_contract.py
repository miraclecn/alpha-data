from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

import duckdb

from alpha_data_local.market_data_bootstrap import build_research_source_db
from tests.fixtures.research_source_fixture import create_research_source_fixture


class IndustryClassificationContractTest(unittest.TestCase):
    def test_industry_name_falls_back_to_code_when_name_is_unavailable(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            source_db = root / "raw.duckdb"
            supplemental_db = root / "supplemental.duckdb"
            target_db = root / "research_source.duckdb"
            create_research_source_fixture(source_db, supplemental_db)

            build_research_source_db(source_db, target_db, supplemental_db)
            conn = duckdb.connect(str(target_db), read_only=True)
            try:
                row = conn.execute(
                    """
                    SELECT industry_code, industry_name
                    FROM stock_bar_normalized_daily
                    WHERE code='000001.SZ' AND trade_date='20240103'
                    """
                ).fetchone()
            finally:
                conn.close()

            self.assertEqual(row, ("bank", "bank"))

    def test_industry_name_available_with_effective_date_join(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            source_db = root / "raw.duckdb"
            supplemental_db = root / "supplemental.duckdb"
            target_db = root / "research_source.duckdb"
            create_research_source_fixture(source_db, supplemental_db)

            conn = duckdb.connect(str(supplemental_db))
            conn.execute("ALTER TABLE industry_classification_pit ADD COLUMN industry_name VARCHAR")
            conn.execute(
                """
                UPDATE industry_classification_pit
                SET industry_name = CASE industry_code
                    WHEN 'bank' THEN '银行'
                    WHEN 'industrial' THEN '工业'
                    WHEN 'tech' THEN '科技'
                    ELSE NULL
                END
                """
            )
            conn.close()

            build_research_source_db(source_db, target_db, supplemental_db)
            conn = duckdb.connect(str(target_db), read_only=True)
            row = conn.execute(
                """
                SELECT industry_code, industry_name
                FROM stock_bar_normalized_daily
                WHERE code='000001.SZ' AND trade_date='20240103'
                """
            ).fetchone()
            self.assertEqual(row, ("bank", "银行"))
            conn.close()

    def test_missing_industry_code_standardizes_to_unknown_without_dropping_bar(self) -> None:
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
            try:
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
            finally:
                conn.close()

            self.assertEqual(row, ("UNKNOWN", "UNKNOWN"))
            self.assertEqual(null_industry_codes, 0)
