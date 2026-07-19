from __future__ import annotations

import json
import subprocess
import tempfile
import unittest
from pathlib import Path

import duckdb

from alpha_data_local.market_data_bootstrap import build_research_source_db
from alpha_data_local.research_source_contract import check_research_source_contract
from tests.fixtures.research_source_fixture import create_research_source_fixture


class BenchmarkViewsTest(unittest.TestCase):
    def test_benchmark_views_are_default_off(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            source_db = root / "raw.duckdb"
            supplemental_db = root / "supplemental.duckdb"
            target_db = root / "research_source.duckdb"
            create_research_source_fixture(source_db, supplemental_db)

            build_research_source_db(source_db, target_db, supplemental_db)

            conn = duckdb.connect(str(target_db), read_only=True)
            try:
                views = {
                    name
                    for (name,) in conn.execute(
                        "SELECT table_name FROM information_schema.views WHERE table_schema='main'"
                    ).fetchall()
                }
            finally:
                conn.close()
            self.assertNotIn("market_benchmark_daily", views)
            self.assertNotIn("industry_benchmark_daily", views)

    def test_default_rebuild_drops_previously_enabled_benchmark_views(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            source_db = root / "raw.duckdb"
            supplemental_db = root / "supplemental.duckdb"
            target_db = root / "research_source.duckdb"
            create_research_source_fixture(source_db, supplemental_db)

            build_research_source_db(
                source_db,
                target_db,
                supplemental_db,
                enable_benchmark_views=True,
            )
            build_research_source_db(source_db, target_db, supplemental_db)

            conn = duckdb.connect(str(target_db), read_only=True)
            try:
                views = {
                    name
                    for (name,) in conn.execute(
                        "SELECT table_name FROM information_schema.views WHERE table_schema='main'"
                    ).fetchall()
                }
            finally:
                conn.close()
            self.assertNotIn("market_benchmark_daily", views)
            self.assertNotIn("industry_benchmark_daily", views)

    def test_benchmark_views_are_additive_and_do_not_change_normalized_schema(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            source_db = root / "raw.duckdb"
            supplemental_db = root / "supplemental.duckdb"
            target_db = root / "research_source.duckdb"
            create_research_source_fixture(source_db, supplemental_db)

            before = build_research_source_db(source_db, target_db, supplemental_db)
            conn = duckdb.connect(str(target_db), read_only=True)
            try:
                schema_before = conn.execute(
                    """
                    SELECT column_name
                    FROM information_schema.columns
                    WHERE table_schema='main'
                      AND table_name='stock_bar_normalized_daily'
                    ORDER BY ordinal_position
                    """
                ).fetchall()
                rows_before = conn.execute(
                    "SELECT count(*) FROM stock_bar_normalized_daily"
                ).fetchone()[0]
            finally:
                conn.close()

            after = build_research_source_db(
                source_db,
                target_db,
                supplemental_db,
                enable_benchmark_views=True,
            )
            conn = duckdb.connect(str(target_db), read_only=True)
            try:
                schema_after = conn.execute(
                    """
                    SELECT column_name
                    FROM information_schema.columns
                    WHERE table_schema='main'
                      AND table_name='stock_bar_normalized_daily'
                    ORDER BY ordinal_position
                    """
                ).fetchall()
                rows_after = conn.execute(
                    "SELECT count(*) FROM stock_bar_normalized_daily"
                ).fetchone()[0]
                market_rows = conn.execute(
                    """
                    SELECT trade_date, horizon_d, label_base, market_ret, sample_count
                    FROM market_benchmark_daily
                    ORDER BY trade_date, horizon_d, label_base
                    """
                ).fetchall()
                industry_rows = conn.execute(
                    """
                    SELECT trade_date, industry_code, horizon_d, label_base, industry_ret, peer_count
                    FROM industry_benchmark_daily
                    ORDER BY trade_date, industry_code, horizon_d, label_base
                    """
                ).fetchall()
            finally:
                conn.close()

            self.assertEqual(schema_after, schema_before)
            self.assertEqual(rows_after, rows_before)
            self.assertNotIn("market_benchmark_daily", before["tables"])
            self.assertIn("market_benchmark_daily", after["tables"])
            self.assertEqual(market_rows[0][:3], ("20240102", 1, "close"))
            self.assertAlmostEqual(market_rows[0][3], 16.64 / 15.3 - 1.0)
            self.assertEqual(market_rows[0][4], 1)
            self.assertEqual(industry_rows[0][:4], ("20240102", "bank", 1, "close"))
            self.assertAlmostEqual(industry_rows[0][4], 16.64 / 15.3 - 1.0)
            self.assertEqual(industry_rows[0][5], 1)

    def test_unknown_industry_is_not_a_real_industry_benchmark(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            source_db = root / "raw.duckdb"
            supplemental_db = root / "supplemental.duckdb"
            target_db = root / "research_source.duckdb"
            create_research_source_fixture(source_db, supplemental_db)

            conn = duckdb.connect(str(supplemental_db))
            conn.execute("DELETE FROM industry_classification_pit WHERE security_id='920001.BJ'")
            conn.close()

            build_research_source_db(
                source_db,
                target_db,
                supplemental_db,
                enable_benchmark_views=True,
            )

            conn = duckdb.connect(str(target_db), read_only=True)
            try:
                unknown_rows = conn.execute(
                    """
                    SELECT count(*)
                    FROM industry_benchmark_daily
                    WHERE industry_code='UNKNOWN'
                    """
                ).fetchone()[0]
            finally:
                conn.close()
            self.assertEqual(unknown_rows, 0)

    def test_strict_contract_passes_when_benchmark_views_are_enabled(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            source_db = root / "raw.duckdb"
            supplemental_db = root / "supplemental.duckdb"
            target_db = root / "research_source.duckdb"
            create_research_source_fixture(source_db, supplemental_db)

            build_research_source_db(
                source_db,
                target_db,
                supplemental_db,
                enable_benchmark_views=True,
            )

            result = check_research_source_contract(
                target_db,
                strict_benchmark_contract=True,
            )
            self.assertTrue(result.ok)
            self.assertEqual(result.errors, ())

    def test_cli_can_build_check_and_export_benchmark_views(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            source_db = root / "raw.duckdb"
            supplemental_db = root / "supplemental.duckdb"
            target_db = root / "research_source.duckdb"
            export_dir = root / "exports"
            create_research_source_fixture(source_db, supplemental_db)

            build = subprocess.run(
                [
                    "python3",
                    "-m",
                    "alpha_data_local",
                    "build-research-source-db",
                    "--source-db",
                    str(source_db),
                    "--target-db",
                    str(target_db),
                    "--supplemental-db",
                    str(supplemental_db),
                    "--enable-benchmark-views",
                ],
                cwd=Path(__file__).resolve().parents[1],
                env={"PYTHONPATH": "src"},
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(build.returncode, 0, msg=build.stderr)

            strict_check = subprocess.run(
                [
                    "python3",
                    "-m",
                    "alpha_data_local",
                    "check-research-source-contract",
                    "--db",
                    str(target_db),
                    "--strict-benchmark-contract",
                ],
                cwd=Path(__file__).resolve().parents[1],
                env={"PYTHONPATH": "src"},
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(strict_check.returncode, 0, msg=strict_check.stderr)

            export = subprocess.run(
                [
                    "python3",
                    "-m",
                    "alpha_data_local",
                    "export-benchmark-views",
                    "--db",
                    str(target_db),
                    "--output-dir",
                    str(export_dir),
                    "--format",
                    "csv",
                ],
                cwd=Path(__file__).resolve().parents[1],
                env={"PYTHONPATH": "src"},
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(export.returncode, 0, msg=export.stderr)
            payload = json.loads(export.stdout)
            self.assertEqual(payload["format"], "csv")
            self.assertTrue((export_dir / "market_benchmark_daily.csv").exists())
            self.assertTrue((export_dir / "industry_benchmark_daily.csv").exists())
