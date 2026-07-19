from __future__ import annotations

import argparse
from dataclasses import asdict
from datetime import date
import json
from pathlib import Path
import sys
from typing import Any

from .dashboard import serve_dashboard, write_dashboard
from .db_summary import summarize_duckdb
from .market_data_bootstrap import build_research_source_db
from .reference_data_staging import (
    DEFAULT_MARKET_EVENT_PAGE_SIZE,
    BenchmarkReferenceDefinition,
    build_tushare_reference_db,
)


def main(argv: list[str] | None = None) -> None:
    args = _parse_args(argv)

    if args.command == "init":
        from .data_ingest.init_workspace import init_workspace

        report = init_workspace(Path(args.workspace))
        _dump_json(
            {
                "workspace": str(report.workspace),
                "actions": [
                    {"path": str(action.path), "action": action.action}
                    for action in report.actions
                ],
            }
        )
        return

    if args.command == "sync":
        from .data_ingest.adapters.akshare_adapter import AKShareAdapter
        from .data_ingest.adapters.baostock_adapter import BaostockAdapter
        from .data_ingest.adapters.tushare_adapter import TushareAdapter
        from .data_ingest.config_models import load_data_sources_config
        from .data_ingest.orchestrator import sync

        config_path = Path(args.config)
        if not config_path.exists():
            _dump_json({"error": f"Config not found: {config_path}. Run 'alpha-data-local init' first."})
            sys.exit(2)
        config = load_data_sources_config(config_path)
        adapter_map: dict[str, Any] = {}
        if config.adapters.get("tushare") and config.adapters["tushare"].enabled:
            try:
                adapter_map["tushare"] = TushareAdapter(
                    fina_indicator_mode=args.fina_indicator_mode,
                    fina_indicator_report_since=(
                        args.fina_indicator_report_since or None
                    ),
                )
            except Exception as exc:  # adapter packages are optional at runtime
                print(f"[WARN] Could not initialise TushareAdapter: {exc}", file=sys.stderr)
        if config.adapters.get("akshare") and config.adapters["akshare"].enabled:
            try:
                adapter_map["akshare"] = AKShareAdapter()
            except Exception as exc:
                print(f"[WARN] Could not initialise AKShareAdapter: {exc}", file=sys.stderr)
        if config.adapters.get("baostock") and config.adapters["baostock"].enabled:
            try:
                adapter_map["baostock"] = BaostockAdapter()
            except Exception as exc:
                print(f"[WARN] Could not initialise BaostockAdapter: {exc}", file=sys.stderr)

        report = sync(
            raw_db_path=Path(args.raw_db),
            config=config,
            adapter_map=adapter_map,
            only=set(args.only.split(",")) if args.only else None,
            reset=set(args.reset.split(",")) if args.reset else None,
            since=args.since or None,
            until=args.until or None,
            dry_run=args.dry_run,
        )
        _dump_json(
            {
                "raw_db_path": report.raw_db_path,
                "started_at": report.started_at,
                "finished_at": report.finished_at,
                "success_count": report.success_count(),
                "failed_count": report.failed_count(),
                "results": [asdict(result) for result in report.results],
            }
        )
        return

    if args.command == "audit-data":
        from .data_ingest.audit import run_audit

        report = run_audit(raw_db_path=Path(args.raw_db), out_dir=Path(args.out_dir))
        _dump_json(asdict(report))
        if report.overall_status == "blocking_failure":
            sys.exit(1)
        return

    if args.command == "build-reference-staging-db":
        benchmarks = [
            _parse_benchmark_reference(value)
            for value in (args.benchmark or ["CSI 800=000906.SH"])
        ]
        result = build_tushare_reference_db(
            target_db=Path(args.target_db),
            benchmarks=benchmarks,
            start_date=args.start_date,
            end_date=args.end_date or date.today().strftime("%Y%m%d"),
            token=args.token or None,
            industry_levels=tuple(args.industry_level or ["L1", "L2", "L3"]),
            index_weight_window_months=args.index_weight_window_months,
            stage_market_events=args.stage_market_events,
            market_event_start_date=args.market_event_start_date or None,
            market_event_end_date=args.market_event_end_date or None,
            market_event_page_size=args.market_event_page_size,
            market_event_request_interval_seconds=args.market_event_request_interval_seconds,
        )
        _dump_json(result)
        return

    if args.command == "build-research-source-db":
        _dump_json(
            build_research_source_db(
                source_db=Path(args.source_db),
                target_db=Path(args.target_db),
                supplemental_db=Path(args.supplemental_db) if args.supplemental_db else None,
                enable_benchmark_views=args.enable_benchmark_views,
            )
        )
        return

    if args.command == "audit-market-data-quality":
        from .market_data_quality import (
            materialize_benchmark_exclusion_flags,
            write_market_data_quality_audit,
        )

        report = write_market_data_quality_audit(
            source_db=Path(args.source_db),
            output_path=Path(args.output),
            min_official_ratio=args.min_official_ratio,
            fail_on_missing_limit=args.fail_on_missing_limit,
            fail_on_high_severity=args.fail_on_high_severity,
            max_unresolved_adj_factor_jump=args.max_unresolved_adj_factor_jump,
            max_missing_limit=args.max_missing_limit,
        )
        if args.materialize_benchmark_exclusions:
            report["benchmark_exclusion_flags"] = materialize_benchmark_exclusion_flags(
                Path(args.source_db)
            )
        _dump_json(report)
        if not report["ok"]:
            sys.exit(1)
        return

    if args.command == "check-research-source-contract":
        from .research_source_contract import check_research_source_contract, result_to_dict

        result = check_research_source_contract(
            Path(args.db),
            strict_benchmark_contract=args.strict_benchmark_contract,
        )
        _dump_json(result_to_dict(result))
        if not result.ok:
            sys.exit(1)
        return

    if args.command == "export-normalized-bars":
        import duckdb

        source_db = Path(args.db).expanduser().resolve()
        output_dir = Path(args.output_dir).expanduser().resolve()
        output_dir.mkdir(parents=True, exist_ok=True)
        format_name = args.format.lower()
        file_name = f"stock_bar_normalized_daily.{ 'parquet' if format_name == 'parquet' else 'csv'}"
        output_path = output_dir / file_name
        escaped_output_path = str(output_path).replace("'", "''")
        conn = duckdb.connect(str(source_db), read_only=True)
        try:
            if format_name == "parquet":
                conn.execute(
                    f"COPY stock_bar_normalized_daily TO '{escaped_output_path}' (FORMAT PARQUET)"
                )
            else:
                conn.execute(
                    f"COPY stock_bar_normalized_daily TO '{escaped_output_path}' (HEADER, DELIMITER ',')"
                )
        finally:
            conn.close()
        _dump_json({"db": str(source_db), "output_path": str(output_path), "format": format_name})
        return

    if args.command == "export-benchmark-views":
        import duckdb

        source_db = Path(args.db).expanduser().resolve()
        output_dir = Path(args.output_dir).expanduser().resolve()
        output_dir.mkdir(parents=True, exist_ok=True)
        format_name = args.format.lower()
        output_paths: dict[str, str] = {}
        conn = duckdb.connect(str(source_db), read_only=True)
        try:
            for table_name in ("market_benchmark_daily", "industry_benchmark_daily"):
                suffix = "parquet" if format_name == "parquet" else "csv"
                output_path = output_dir / f"{table_name}.{suffix}"
                escaped_output_path = str(output_path).replace("'", "''")
                if format_name == "parquet":
                    conn.execute(
                        f"COPY {table_name} TO '{escaped_output_path}' (FORMAT PARQUET)"
                    )
                else:
                    conn.execute(
                        f"COPY {table_name} TO '{escaped_output_path}' (HEADER, DELIMITER ',')"
                    )
                output_paths[table_name] = str(output_path)
        finally:
            conn.close()
        _dump_json({"db": str(source_db), "output_paths": output_paths, "format": format_name})
        return

    if args.command == "inspect-db":
        _dump_json(summarize_duckdb(Path(args.db)))
        return

    if args.command == "export-dashboard":
        summary = summarize_duckdb(Path(args.db))
        output_path = write_dashboard(summary, Path(args.out))
        _dump_json({"output_path": str(output_path), "database_path": summary["database_path"]})
        return

    if args.command == "serve":
        print(f"Serving Alpha Data Local at http://{args.host}:{args.port}", file=sys.stderr)
        serve_dashboard(Path(args.db), host=args.host, port=args.port)
        return

    raise ValueError(f"Unsupported command: {args.command}")


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="alpha-data-local",
        description="Local A-share data ingestion, DuckDB audit, and dashboard tools.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    init_cmd = subparsers.add_parser("init", help="Create .env, config/data_sources.toml, and output/.")
    init_cmd.add_argument("--workspace", default=".", help="Workspace root directory.")

    sync_cmd = subparsers.add_parser("sync", help="Sync A-share datasets into output/raw.duckdb.")
    sync_cmd.add_argument("--raw-db", default="output/raw.duckdb")
    sync_cmd.add_argument("--config", default="config/data_sources.toml")
    sync_cmd.add_argument("--only", default="")
    sync_cmd.add_argument("--reset", default="")
    sync_cmd.add_argument("--since", default="")
    sync_cmd.add_argument("--until", default="")
    sync_cmd.add_argument(
        "--fina-indicator-mode",
        choices=("daily", "weekly"),
        default="daily",
    )
    sync_cmd.add_argument("--fina-indicator-report-since", default="")
    sync_cmd.add_argument("--dry-run", action="store_true", default=False)

    audit_cmd = subparsers.add_parser("audit-data", help="Run checks on a raw DuckDB.")
    audit_cmd.add_argument("--raw-db", default="output/raw.duckdb")
    audit_cmd.add_argument("--out-dir", default="output/audit")

    ref_cmd = subparsers.add_parser(
        "build-reference-staging-db",
        help="Stage PIT benchmark, industry, and market-event reference tables.",
    )
    ref_cmd.add_argument("--target-db", default="output/pit_reference_staging.duckdb")
    ref_cmd.add_argument("--start-date", default="20140101")
    ref_cmd.add_argument("--end-date", default="")
    ref_cmd.add_argument("--benchmark", action="append", default=[])
    ref_cmd.add_argument("--industry-level", action="append", choices=["L1", "L2", "L3"], default=[])
    ref_cmd.add_argument("--index-weight-window-months", type=int, default=1)
    ref_cmd.add_argument("--stage-market-events", action="store_true")
    ref_cmd.add_argument("--market-event-start-date", default="")
    ref_cmd.add_argument("--market-event-end-date", default="")
    ref_cmd.add_argument("--market-event-page-size", type=int, default=DEFAULT_MARKET_EVENT_PAGE_SIZE)
    ref_cmd.add_argument("--market-event-request-interval-seconds", type=float, default=0.0)
    ref_cmd.add_argument("--token", default="")

    build_cmd = subparsers.add_parser(
        "build-research-source-db",
        help="Build the PIT research DuckDB from a localized raw DuckDB.",
    )
    build_cmd.add_argument("--source-db", default="output/raw.duckdb")
    build_cmd.add_argument("--target-db", default="output/research_source.duckdb")
    build_cmd.add_argument("--supplemental-db", default="")
    build_cmd.add_argument(
        "--enable-benchmark-views",
        action="store_true",
        default=False,
        help="Also create optional v2 market_benchmark_daily and industry_benchmark_daily views.",
    )

    quality_cmd = subparsers.add_parser(
        "audit-market-data-quality",
        help="Write a JSON quality audit for a research-source DuckDB.",
    )
    quality_cmd.add_argument("--source-db", "--db", dest="source_db", default="output/research_source.duckdb")
    quality_cmd.add_argument(
        "--output",
        "--output-json",
        dest="output",
        default=f"output/audits/market_data_quality_{date.today().strftime('%Y%m%d')}.json",
    )
    quality_cmd.add_argument("--min-official-ratio", type=float, default=None)
    quality_cmd.add_argument("--fail-on-missing-limit", action="store_true")
    quality_cmd.add_argument("--fail-on-high-severity", action="store_true")
    quality_cmd.add_argument("--max-unresolved-adj-factor-jump", type=int, default=None)
    quality_cmd.add_argument("--max-missing-limit", type=int, default=None)
    quality_cmd.add_argument(
        "--materialize-benchmark-exclusions",
        action="store_true",
        default=False,
        help="Materialize benchmark_exclusion_flags from ML-label unusable quality windows.",
    )

    contract_cmd = subparsers.add_parser(
        "check-research-source-contract",
        help="Check whether research_source.duckdb satisfies VPA/ML source contract.",
    )
    contract_cmd.add_argument("--db", default="output/research_source.duckdb")
    contract_cmd.add_argument(
        "--strict-benchmark-contract",
        action="store_true",
        default=False,
        help="Treat missing optional benchmark views as contract errors.",
    )

    export_normalized_cmd = subparsers.add_parser(
        "export-normalized-bars",
        help="Export stock_bar_normalized_daily as Parquet or CSV.",
    )
    export_normalized_cmd.add_argument("--db", default="output/research_source.duckdb")
    export_normalized_cmd.add_argument(
        "--output-dir",
        default="output/exports/stock_bar_normalized_daily",
    )
    export_normalized_cmd.add_argument("--format", choices=["parquet", "csv"], default="parquet")

    export_benchmark_cmd = subparsers.add_parser(
        "export-benchmark-views",
        help="Export optional market_benchmark_daily and industry_benchmark_daily as Parquet or CSV.",
    )
    export_benchmark_cmd.add_argument("--db", default="output/research_source.duckdb")
    export_benchmark_cmd.add_argument(
        "--output-dir",
        default="output/exports/benchmark_views",
    )
    export_benchmark_cmd.add_argument("--format", choices=["parquet", "csv"], default="parquet")

    inspect_cmd = subparsers.add_parser("inspect-db", help="Print a DuckDB table summary as JSON.")
    inspect_cmd.add_argument("--db", default="output/research_source.duckdb")

    export_cmd = subparsers.add_parser("export-dashboard", help="Write a standalone HTML data dashboard.")
    export_cmd.add_argument("--db", default="output/research_source.duckdb")
    export_cmd.add_argument("--out", default="output/dashboard.html")

    serve_cmd = subparsers.add_parser("serve", help="Serve the local data dashboard.")
    serve_cmd.add_argument("--db", default="output/research_source.duckdb")
    serve_cmd.add_argument("--host", default="127.0.0.1")
    serve_cmd.add_argument("--port", type=int, default=8765)

    return parser.parse_args(argv)


def _parse_benchmark_reference(value: str) -> BenchmarkReferenceDefinition:
    benchmark_id, separator, index_code = value.partition("=")
    if not separator or not benchmark_id.strip() or not index_code.strip():
        raise ValueError(
            "Benchmark references must use '<benchmark_id>=<index_code>', "
            f"got: {value}"
        )
    return BenchmarkReferenceDefinition(
        benchmark_id=benchmark_id.strip(),
        index_code=index_code.strip(),
    )


def _dump_json(payload: object) -> None:
    print(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True))
