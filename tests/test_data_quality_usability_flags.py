from __future__ import annotations

import unittest

from alpha_data_local.market_data_quality import (
    DataQualityIssueType,
    data_quality_usability_rule,
)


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

