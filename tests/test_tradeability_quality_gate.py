from __future__ import annotations

import json
import subprocess
import tempfile
import unittest
from pathlib import Path

from alpha_data_local.market_data_bootstrap import build_research_source_db
from tests.fixtures.research_source_fixture import create_research_source_fixture


class TradeabilityQualityGateTest(unittest.TestCase):
    def test_quality_audit_includes_tradeability_ratios(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            source_db = root / "raw.duckdb"
            supplemental_db = root / "supplemental.duckdb"
            target_db = root / "research_source.duckdb"
            audit_json = root / "audit.json"
            create_research_source_fixture(source_db, supplemental_db)
            build_research_source_db(source_db, target_db, supplemental_db)

            result = subprocess.run(
                [
                    "python3",
                    "-m",
                    "alpha_data_local",
                    "audit-market-data-quality",
                    "--db",
                    str(target_db),
                    "--output-json",
                    str(audit_json),
                ],
                cwd=Path(__file__).resolve().parents[1],
                env={"PYTHONPATH": "src"},
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(result.returncode, 0, msg=result.stderr)
            payload = json.loads(audit_json.read_text(encoding="utf-8"))
            self.assertIn("official_ratio", payload["summary"])
            self.assertIn("fallback_ratio", payload["summary"])
            self.assertIn("missing_limit_count", payload["summary"])
            self.assertIn("unresolved_adj_factor_jump_count", payload["summary"])
            self.assertIn("medium_issue_count", payload["summary"])
            self.assertIn("high_issue_count", payload["summary"])

    def test_quality_audit_can_fail_on_threshold(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            source_db = root / "raw.duckdb"
            supplemental_db = root / "supplemental.duckdb"
            target_db = root / "research_source.duckdb"
            audit_json = root / "audit.json"
            create_research_source_fixture(source_db, supplemental_db)
            build_research_source_db(source_db, target_db, supplemental_db)

            result = subprocess.run(
                [
                    "python3",
                    "-m",
                    "alpha_data_local",
                    "audit-market-data-quality",
                    "--db",
                    str(target_db),
                    "--output-json",
                    str(audit_json),
                    "--min-official-ratio",
                    "0.95",
                ],
                cwd=Path(__file__).resolve().parents[1],
                env={"PYTHONPATH": "src"},
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertNotEqual(result.returncode, 0)
