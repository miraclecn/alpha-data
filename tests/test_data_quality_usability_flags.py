from __future__ import annotations

from datetime import datetime
import tempfile
import unittest
from pathlib import Path

import duckdb

from alpha_data_local.market_data_quality import (
    DataQualityIssueType,
    data_quality_usability_rule,
    materialize_data_quality_usability_flags,
)
from tests.fixtures.research_source_fixture import create_data_quality_usability_fixture


class DataQualityUsabilityRulesTest(unittest.TestCase):
    def test_missing_limit_rule_allows_research_but_restricts_execution(self) -> None:
        rule = data_quality_usability_rule(DataQualityIssueType.MISSING_LIMIT.value)

        self.assertEqual(rule.issue_severity, "MEDIUM")
        self.assertTrue(rule.usable_for_vpa)
        self.assertTrue(rule.usable_for_ml_feature)
        self.assertTrue(rule.usable_for_ml_label)
        self.assertFalse(rule.usable_for_backtest)
        self.assertTrue(rule.execution_restricted)

    def test_unresolved_adj_factor_jump_rule_quarantines_downstream_use(self) -> None:
        rule = data_quality_usability_rule(
            DataQualityIssueType.UNRESOLVED_ADJ_FACTOR_JUMP.value
        )

        self.assertEqual(rule.issue_severity, "HIGH")
        self.assertFalse(rule.usable_for_vpa)
        self.assertFalse(rule.usable_for_ml_feature)
        self.assertFalse(rule.usable_for_ml_label)
        self.assertFalse(rule.usable_for_backtest)
        self.assertTrue(rule.execution_restricted)

    def test_unknown_issue_type_raises_clear_error(self) -> None:
        with self.assertRaisesRegex(ValueError, "Unsupported data quality issue type"):
            data_quality_usability_rule("UNKNOWN")


class DataQualityUsabilityFlagsTest(unittest.TestCase):
    def test_materializes_missing_limit_and_unresolved_jump_flags(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = Path(temp_dir) / "research_source.duckdb"
            expected = create_data_quality_usability_fixture(db_path)

            result = materialize_data_quality_usability_flags(db_path)

            self.assertEqual(result["data_quality_usability_flags_rows"], 2)
            conn = duckdb.connect(str(db_path), read_only=True)
            try:
                missing_limit = conn.execute(
                    """
                    SELECT
                        issue_severity,
                        usable_for_vpa,
                        usable_for_ml_feature,
                        usable_for_ml_label,
                        usable_for_backtest,
                        execution_restricted,
                        affected_start,
                        affected_end
                    FROM data_quality_usability_flags
                    WHERE issue_type='MISSING_LIMIT'
                    """
                ).fetchone()
                self.assertEqual(
                    missing_limit,
                    (
                        "MEDIUM",
                        True,
                        True,
                        True,
                        False,
                        True,
                        expected["missing_limit_trade_date"],
                        expected["missing_limit_trade_date"],
                    ),
                )

                jump = conn.execute(
                    """
                    SELECT
                        issue_severity,
                        usable_for_vpa,
                        usable_for_ml_feature,
                        usable_for_ml_label,
                        usable_for_backtest,
                        execution_restricted,
                        affected_start,
                        affected_end
                    FROM data_quality_usability_flags
                    WHERE issue_type='UNRESOLVED_ADJ_FACTOR_JUMP'
                    """
                ).fetchone()
                self.assertEqual(
                    jump,
                    (
                        "HIGH",
                        False,
                        False,
                        False,
                        False,
                        True,
                        expected["jump_affected_start"],
                        expected["jump_affected_end"],
                    ),
                )

                ok_count = conn.execute(
                    """
                    SELECT count(*)
                    FROM data_quality_usability_flags
                    WHERE code=? AND trade_date=?
                    """,
                    [expected["code"], expected["ok_trade_date"]],
                ).fetchone()[0]
                self.assertEqual(ok_count, 0)
            finally:
                conn.close()

    def test_unresolved_jump_window_uses_trading_sequence_not_calendar_days(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = Path(temp_dir) / "research_source.duckdb"
            expected = create_data_quality_usability_fixture(db_path)
            materialize_data_quality_usability_flags(db_path)

            conn = duckdb.connect(str(db_path), read_only=True)
            try:
                affected_start, affected_end = conn.execute(
                    """
                    SELECT affected_start, affected_end
                    FROM data_quality_usability_flags
                    WHERE issue_type='UNRESOLVED_ADJ_FACTOR_JUMP'
                    """
                ).fetchone()
            finally:
                conn.close()

            self.assertEqual(affected_start, expected["jump_affected_start"])
            self.assertEqual(affected_end, expected["jump_affected_end"])
            calendar_days = (
                datetime.strptime(expected["jump_trade_date"], "%Y%m%d")
                - datetime.strptime(affected_start, "%Y%m%d")
            ).days
            self.assertGreater(calendar_days, 60)

