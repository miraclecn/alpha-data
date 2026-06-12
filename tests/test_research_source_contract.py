from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

import duckdb

from alpha_data_local.contracts import NORMALIZED_STOCK_BAR_COLUMNS
from alpha_data_local.market_data_bootstrap import build_research_source_db
from alpha_data_local.market_data_quality import summarize_market_data_quality
from alpha_data_local.research_source_contract import check_research_source_contract
from tests.fixtures.research_source_fixture import (
    create_minimal_ml_research_source_fixture,
    create_research_source_fixture,
)


class ResearchSourceContractTest(unittest.TestCase):
    def test_normalized_columns_constant(self) -> None:
        self.assertEqual(
            NORMALIZED_STOCK_BAR_COLUMNS,
            [
                "trade_date",
                "code",
                "open",
                "high",
                "low",
                "close",
                "prev_close",
                "volume",
                "amount",
                "turnover_rate",
                "is_st",
                "is_paused",
                "limit_up",
                "limit_down",
                "industry_code",
                "industry_name",
            ],
        )
        forbidden = {"adv20_amount", "future_ret", "can_buy_next_open", "predictions"}
        self.assertTrue(forbidden.isdisjoint(set(NORMALIZED_STOCK_BAR_COLUMNS)))

    def test_contract_check_passes_with_fixture(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            source_db = root / "raw.duckdb"
            supplemental_db = root / "supplemental.duckdb"
            target_db = root / "research_source.duckdb"
            create_research_source_fixture(source_db, supplemental_db)
            build_research_source_db(source_db, target_db, supplemental_db)

            result = check_research_source_contract(target_db)

            self.assertTrue(result.ok)
            self.assertEqual(result.errors, ())

    def test_contract_check_warns_for_missing_optional_benchmark_views_by_default(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            source_db = root / "raw.duckdb"
            supplemental_db = root / "supplemental.duckdb"
            target_db = root / "research_source.duckdb"
            create_research_source_fixture(source_db, supplemental_db)
            build_research_source_db(source_db, target_db, supplemental_db)

            result = check_research_source_contract(target_db)

            self.assertTrue(result.ok)
            self.assertEqual(result.errors, ())
            self.assertIn("Missing optional benchmark view/table: market_benchmark_daily", result.warnings)
            self.assertIn("Missing optional benchmark view/table: industry_benchmark_daily", result.warnings)

    def test_contract_check_strict_benchmark_requires_optional_views(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            source_db = root / "raw.duckdb"
            supplemental_db = root / "supplemental.duckdb"
            target_db = root / "research_source.duckdb"
            create_research_source_fixture(source_db, supplemental_db)
            build_research_source_db(source_db, target_db, supplemental_db)

            result = check_research_source_contract(
                target_db,
                strict_benchmark_contract=True,
            )

            self.assertFalse(result.ok)
            self.assertIn("Missing optional benchmark view/table: market_benchmark_daily", result.errors)
            self.assertIn("Missing optional benchmark view/table: industry_benchmark_daily", result.errors)

    def test_contract_check_warns_for_missing_industry_name_only(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = Path(temp_dir) / "research_source.duckdb"
            conn = duckdb.connect(str(db_path))
            conn.execute("CREATE TABLE daily_bar_pit (x INT)")
            conn.execute("CREATE TABLE tradeability_state_daily (x INT)")
            conn.execute(
                """
                CREATE VIEW stock_bar_normalized_daily AS
                SELECT
                    '' AS trade_date, '' AS code, 0.0 AS open, 0.0 AS high, 0.0 AS low,
                    0.0 AS close, 0.0 AS prev_close, 0.0 AS volume, 0.0 AS amount,
                    0.0 AS turnover_rate, FALSE AS is_st, FALSE AS is_paused,
                    0.0 AS limit_up, 0.0 AS limit_down, '' AS industry_code
                """
            )
            conn.close()

            result = check_research_source_contract(db_path)
            self.assertTrue(result.ok)
            self.assertEqual(result.errors, ())
            self.assertTrue(result.warnings)

    def test_minimal_ml_fixture_covers_contract_and_quality(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = Path(temp_dir) / "research_source_fixture.duckdb"
            create_minimal_ml_research_source_fixture(db_path)

            result = check_research_source_contract(db_path)
            self.assertTrue(result.ok)
            conn = duckdb.connect(str(db_path), read_only=True)
            total_rows = conn.execute("SELECT count(*) FROM stock_bar_normalized_daily").fetchone()[0]
            unique_dates = conn.execute(
                "SELECT count(DISTINCT trade_date) FROM stock_bar_normalized_daily"
            ).fetchone()[0]
            suspended_rows = conn.execute(
                "SELECT count(*) FROM stock_bar_normalized_daily WHERE is_paused"
            ).fetchone()[0]
            st_rows = conn.execute(
                "SELECT count(*) FROM stock_bar_normalized_daily WHERE is_st"
            ).fetchone()[0]
            limit_up_rows = conn.execute(
                "SELECT count(*) FROM stock_bar_normalized_daily WHERE abs(open - limit_up) < 1e-9"
            ).fetchone()[0]
            limit_down_rows = conn.execute(
                "SELECT count(*) FROM stock_bar_normalized_daily WHERE abs(open - limit_down) < 1e-9"
            ).fetchone()[0]
            changed_industry = conn.execute(
                """
                SELECT count(DISTINCT industry_name)
                FROM stock_bar_normalized_daily
                WHERE code='000001.SZ'
                """
            ).fetchone()[0]
            conn.close()

            quality = summarize_market_data_quality(db_path)
            self.assertEqual(total_rows, 50)
            self.assertEqual(unique_dates, 25)
            self.assertGreaterEqual(suspended_rows, 1)
            self.assertGreaterEqual(st_rows, 1)
            self.assertGreaterEqual(limit_up_rows, 1)
            self.assertGreaterEqual(limit_down_rows, 1)
            self.assertEqual(changed_industry, 2)
            self.assertEqual(quality.tradeability_rows, 50)
