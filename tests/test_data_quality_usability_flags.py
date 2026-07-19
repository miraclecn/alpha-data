from __future__ import annotations

from datetime import datetime
import json
import subprocess
import tempfile
import unittest
from pathlib import Path

import duckdb

from alpha_data_local.market_data_quality import (
    DataQualityIssueType,
    data_quality_usability_rule,
    materialize_benchmark_exclusion_flags,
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

    def test_missing_industry_code_rule_preserves_downstream_usability(self) -> None:
        rule = data_quality_usability_rule(
            DataQualityIssueType.MISSING_INDUSTRY_CODE.value
        )

        self.assertEqual(rule.issue_severity, "LOW")
        self.assertTrue(rule.usable_for_vpa)
        self.assertTrue(rule.usable_for_ml_feature)
        self.assertTrue(rule.usable_for_ml_label)
        self.assertTrue(rule.usable_for_backtest)
        self.assertFalse(rule.execution_restricted)

    def test_incomplete_trading_date_rule_blocks_downstream_daily_use(self) -> None:
        rule = data_quality_usability_rule(
            DataQualityIssueType.INCOMPLETE_TRADING_DATE.value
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
    def test_downstream_compatibility_fixture_shape(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = Path(temp_dir) / "research_source.duckdb"
            expected = create_data_quality_usability_fixture(db_path)

            conn = duckdb.connect(str(db_path), read_only=True)
            try:
                trade_dates, securities = conn.execute(
                    """
                    SELECT count(DISTINCT trade_date), count(DISTINCT security_id)
                    FROM daily_bar_pit
                    """
                ).fetchone()
                missing_limit_rows = conn.execute(
                    """
                    SELECT count(*)
                    FROM tradeability_state_daily
                    WHERE up_limit IS NULL OR down_limit IS NULL
                    """
                ).fetchone()[0]
                unresolved_rows = conn.execute(
                    "SELECT count(*) FROM corporate_action_exception_ledger"
                ).fetchone()[0]
                missing_industry_rows = conn.execute(
                    """
                    SELECT count(*)
                    FROM stock_bar_normalized_daily
                    WHERE industry_code='UNKNOWN'
                    """
                ).fetchone()[0]
                ok_rows = conn.execute(
                    """
                    SELECT count(*)
                    FROM daily_bar_pit
                    WHERE security_id=? AND trade_date=?
                    """,
                    [expected["code"], expected["ok_trade_date"]],
                ).fetchone()[0]
            finally:
                conn.close()

            self.assertGreaterEqual(trade_dates, 80)
            self.assertEqual(securities, 1)
            self.assertEqual(missing_limit_rows, 1)
            self.assertEqual(missing_industry_rows, 1)
            self.assertEqual(unresolved_rows, 1)
            self.assertEqual(ok_rows, 1)

    def test_materializes_missing_limit_and_unresolved_jump_flags(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = Path(temp_dir) / "research_source.duckdb"
            expected = create_data_quality_usability_fixture(db_path)

            result = materialize_data_quality_usability_flags(db_path)

            self.assertEqual(result["data_quality_usability_flags_rows"], 3)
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

                missing_industry = conn.execute(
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
                    WHERE issue_type='MISSING_INDUSTRY_CODE'
                    """
                ).fetchone()
                self.assertEqual(
                    missing_industry,
                    (
                        "LOW",
                        True,
                        True,
                        True,
                        True,
                        False,
                        expected["missing_industry_trade_date"],
                        expected["missing_industry_trade_date"],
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

    def test_benchmark_exclusion_flags_expand_high_severity_windows(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = Path(temp_dir) / "research_source.duckdb"
            expected = create_data_quality_usability_fixture(db_path)

            result = materialize_benchmark_exclusion_flags(db_path)

            self.assertEqual(result["benchmark_exclusion_flags_rows"], 71)
            conn = duckdb.connect(str(db_path), read_only=True)
            try:
                missing_limit_excluded = conn.execute(
                    """
                    SELECT count(*)
                    FROM benchmark_exclusion_flags
                    WHERE trade_date=? AND code=? AND issue_type='MISSING_LIMIT'
                    """,
                    [expected["missing_limit_trade_date"], expected["code"]],
                ).fetchone()[0]
                missing_industry_excluded = conn.execute(
                    """
                    SELECT count(*)
                    FROM benchmark_exclusion_flags
                    WHERE trade_date=? AND code=? AND issue_type='MISSING_INDUSTRY_CODE'
                    """,
                    [expected["missing_industry_trade_date"], expected["code"]],
                ).fetchone()[0]
                jump_window_rows = conn.execute(
                    """
                    SELECT min(trade_date), max(trade_date), count(*)
                    FROM benchmark_exclusion_flags
                    WHERE code=? AND issue_type='UNRESOLVED_ADJ_FACTOR_JUMP'
                    """,
                    [expected["code"]],
                ).fetchone()
            finally:
                conn.close()

            self.assertEqual(missing_limit_excluded, 0)
            self.assertEqual(missing_industry_excluded, 0)
            self.assertEqual(
                jump_window_rows,
                (expected["jump_affected_start"], expected["jump_affected_end"], 71),
            )

    def test_incomplete_trading_date_flags_present_rows(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = Path(temp_dir) / "research_source.duckdb"
            conn = duckdb.connect(str(db_path))
            try:
                conn.execute(
                    """
                    CREATE TABLE daily_bar_pit (
                        security_id VARCHAR,
                        trade_date VARCHAR
                    )
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE tradeability_state_daily (
                        security_id VARCHAR,
                        trade_date VARCHAR,
                        up_limit DOUBLE,
                        down_limit DOUBLE
                    )
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE corporate_action_exception_ledger (
                        security_id VARCHAR,
                        trade_date VARCHAR,
                        previous_trade_date VARCHAR,
                        factor_ratio DOUBLE,
                        triage_class VARCHAR
                    )
                    """
                )
                for trade_date, codes in (
                    ("20240102", ("AAA", "BBB", "CCC")),
                    ("20240103", ("AAA",)),
                    ("20240104", ("AAA", "BBB", "CCC")),
                ):
                    for code in codes:
                        conn.execute(
                            "INSERT INTO daily_bar_pit VALUES (?, ?)",
                            [code, trade_date],
                        )
                        conn.execute(
                            "INSERT INTO tradeability_state_daily VALUES (?, ?, 11.0, 9.0)",
                            [code, trade_date],
                        )
                conn.execute(
                    """
                    CREATE VIEW stock_bar_normalized_daily AS
                    SELECT
                        trade_date,
                        security_id AS code,
                        'bank' AS industry_code
                    FROM daily_bar_pit
                    """
                )
            finally:
                conn.close()

            materialize_data_quality_usability_flags(db_path)

            conn = duckdb.connect(str(db_path), read_only=True)
            try:
                rows = conn.execute(
                    """
                    SELECT
                        trade_date,
                        code,
                        issue_severity,
                        usable_for_vpa,
                        usable_for_ml_feature,
                        usable_for_ml_label,
                        usable_for_backtest,
                        execution_restricted,
                        affected_start,
                        affected_end,
                        issue_detail
                    FROM data_quality_usability_flags
                    WHERE issue_type='INCOMPLETE_TRADING_DATE'
                    """
                ).fetchall()
            finally:
                conn.close()

            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0][:10], (
                "20240103",
                "AAA",
                "HIGH",
                False,
                False,
                False,
                False,
                True,
                "20240103",
                "20240103",
            ))
            self.assertIn("row_count=1", rows[0][10])

    def test_audit_cli_outputs_usability_counts_and_defaults_to_success(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            db_path = root / "research_source.duckdb"
            output_json = root / "quality.json"
            create_data_quality_usability_fixture(db_path)

            result = subprocess.run(
                [
                    "python3",
                    "-m",
                    "alpha_data_local",
                    "audit-market-data-quality",
                    "--db",
                    str(db_path),
                    "--output-json",
                    str(output_json),
                ],
                cwd=Path(__file__).resolve().parents[1],
                env={"PYTHONPATH": "src"},
                capture_output=True,
                text=True,
                check=False,
            )

            self.assertEqual(result.returncode, 0, msg=result.stderr)
            payload = json.loads(output_json.read_text(encoding="utf-8"))
            summary = payload["summary"]
            self.assertEqual(summary["missing_limit_count"], 1)
            self.assertEqual(summary["unresolved_adj_factor_jump_count"], 1)
            self.assertEqual(summary["missing_industry_code_count"], 1)
            self.assertEqual(summary["low_issue_count"], 1)
            self.assertEqual(summary["medium_issue_count"], 1)
            self.assertEqual(summary["high_issue_count"], 1)
            self.assertEqual(summary["unusable_for_vpa_count"], 1)
            self.assertEqual(summary["unusable_for_ml_feature_count"], 1)
            self.assertEqual(summary["unusable_for_ml_label_count"], 1)
            self.assertEqual(summary["unusable_for_backtest_count"], 2)
            self.assertEqual(summary["execution_restricted_count"], 2)

    def test_audit_cli_can_fail_on_high_severity_or_thresholds(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            db_path = root / "research_source.duckdb"
            output_json = root / "quality.json"
            create_data_quality_usability_fixture(db_path)

            result = subprocess.run(
                [
                    "python3",
                    "-m",
                    "alpha_data_local",
                    "audit-market-data-quality",
                    "--db",
                    str(db_path),
                    "--output-json",
                    str(output_json),
                    "--fail-on-high-severity",
                ],
                cwd=Path(__file__).resolve().parents[1],
                env={"PYTHONPATH": "src"},
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertNotEqual(result.returncode, 0)

    def test_audit_cli_can_materialize_benchmark_exclusion_flags(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            db_path = root / "research_source.duckdb"
            output_json = root / "quality.json"
            create_data_quality_usability_fixture(db_path)

            result = subprocess.run(
                [
                    "python3",
                    "-m",
                    "alpha_data_local",
                    "audit-market-data-quality",
                    "--db",
                    str(db_path),
                    "--output-json",
                    str(output_json),
                    "--materialize-benchmark-exclusions",
                ],
                cwd=Path(__file__).resolve().parents[1],
                env={"PYTHONPATH": "src"},
                capture_output=True,
                text=True,
                check=False,
            )

            self.assertEqual(result.returncode, 0, msg=result.stderr)
            payload = json.loads(result.stdout)
            self.assertEqual(
                payload["benchmark_exclusion_flags"]["benchmark_exclusion_flags_rows"],
                71,
            )
            conn = duckdb.connect(str(db_path), read_only=True)
            try:
                row_count = conn.execute(
                    "SELECT count(*) FROM benchmark_exclusion_flags"
                ).fetchone()[0]
            finally:
                conn.close()
            self.assertEqual(row_count, 71)

            result = subprocess.run(
                [
                    "python3",
                    "-m",
                    "alpha_data_local",
                    "audit-market-data-quality",
                    "--db",
                    str(db_path),
                    "--output-json",
                    str(output_json),
                    "--max-unresolved-adj-factor-jump",
                    "0",
                ],
                cwd=Path(__file__).resolve().parents[1],
                env={"PYTHONPATH": "src"},
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertNotEqual(result.returncode, 0)

            result = subprocess.run(
                [
                    "python3",
                    "-m",
                    "alpha_data_local",
                    "audit-market-data-quality",
                    "--db",
                    str(db_path),
                    "--output-json",
                    str(output_json),
                    "--max-missing-limit",
                    "0",
                ],
                cwd=Path(__file__).resolve().parents[1],
                env={"PYTHONPATH": "src"},
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertNotEqual(result.returncode, 0)
