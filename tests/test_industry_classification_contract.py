from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

import duckdb

from alpha_data_local.market_data_bootstrap import build_research_source_db
from tests.fixtures.research_source_fixture import create_research_source_fixture


class IndustryClassificationContractTest(unittest.TestCase):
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

