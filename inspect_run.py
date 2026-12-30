#!/usr/bin/env python3
"""CLI entrypoint for db-inspector (Phase 1 MySQL MVP)."""

from __future__ import annotations

import argparse
import logging
import sys
import time
from datetime import datetime
from pathlib import Path

from collectors.mysql_autoinc import MySQLAutoIncCollector
from collectors.registry import build_collectors
from core.config_loader import load_all_configs
from core.evaluator import evaluate_inspection
from core.heartbeat import write_heartbeat
from core.mock_data import MockPrometheusClient, build_mock_store, mock_direct_fetcher
from core.models import InspectContext
from core.notifier import send_notification
from core.reporter import compute_report_url, render_markdown_summary, write_html_report
from core.store import BaseOpsStore, MemoryOpsStore, MySQLOpsStore


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Automated daily heterogeneous database inspection engine."
    )
    parser.add_argument(
        "--config-dir",
        type=Path,
        default=Path("config"),
        help="Path to YAML configuration directory (default: config).",
    )
    parser.add_argument(
        "--settings",
        type=Path,
        default=None,
        help="Optional explicit path to settings.yaml.",
    )
    parser.add_argument(
        "--mode",
        type=str,
        default="daily",
        choices=["daily", "weekly-autoinc"],
        help="Inspection mode: daily (default) or weekly-autoinc (MySQL 5.7-safe offline scan).",
    )
    parser.add_argument(
        "--allow-primary-autoinc",
        action="store_true",
        help="Allow weekly-autoinc scan on non-5.7 primaries (5.7 primaries are always skipped).",
    )
    parser.add_argument(
        "--autoinc-max-tables",
        type=int,
        default=2000,
        help="Circuit breaker table limit for weekly-autoinc scan (default: 2000).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Use in-memory store, skip webhook notify and default heartbeat write.",
    )
    parser.add_argument(
        "--mock",
        action="store_true",
        help="Use built-in mock Prometheus, Direct MySQL, and historical snapshot data.",
    )
    parser.add_argument(
        "--engine",
        type=str,
        default="",
        help="Filter target instances by comma-separated engines (e.g. mysql,tidb,oracle,rds_mysql).",
    )
    parser.add_argument(
        "--biz",
        type=str,
        default="",
        help="Filter target instances by business line (biz).",
    )
    parser.add_argument(
        "--only-id",
        type=str,
        default="",
        help="Filter target instances by comma-separated instance IDs.",
    )
    parser.add_argument(
        "--skip-direct",
        action="store_true",
        help="Skip Channel B direct read-only database checks.",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=None,
        help="Override HTML report output directory.",
    )
    parser.add_argument(
        "--heartbeat-file",
        type=Path,
        default=None,
        help="Explicitly write Prometheus textfile heartbeat to this path (works in --dry-run).",
    )
    parser.add_argument(
        "--log-level",
        type=str,
        default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        help="Logging verbosity (default: INFO).",
    )
    return parser.parse_args(argv)


def _filter_instances(all_instances, biz: str, only_id: str, engine: str = ""):
    targets = list(all_instances)
    is_partial = False
    if engine.strip():
        wanted_engines = {item.strip() for item in engine.split(",") if item.strip()}
        targets = [i for i in targets if i.engine in wanted_engines]
        is_partial = True
    if biz.strip():
        biz_val = biz.strip()
        targets = [i for i in targets if i.biz == biz_val]
        is_partial = True
    if only_id.strip():
        wanted = {item.strip() for item in only_id.split(",") if item.strip()}
        targets = [i for i in targets if i.id in wanted]
        is_partial = True
    return targets, is_partial


def _build_store(args: argparse.Namespace, settings: dict, all_instances) -> BaseOpsStore:
    if args.mock:
        return build_mock_store(all_instances)
    if args.dry_run or not (settings.get("ops_db") or {}).get("enabled", True):
        return MemoryOpsStore()
    return MySQLOpsStore(settings["ops_db"])


def run(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        stream=sys.stderr,
    )

    wall_start = time.monotonic()
    started_at = datetime.now()
    run_id = started_at.strftime("%Y%m%d_%H%M%S")

    settings, all_instances, sync_links, rules, baseline_vars = load_all_configs(
        config_dir=args.config_dir,
        settings_path=args.settings,
    )
    target_instances, is_partial = _filter_instances(
        all_instances, args.biz, args.only_id, engine=args.engine
    )

    context = InspectContext(
        run_id=run_id,
        started_at=started_at,
        all_instances=all_instances,
        target_instances=target_instances,
        sync_links=sync_links,
        rules=rules,
        baseline_vars=baseline_vars,
        settings=settings,
        is_partial_filter=is_partial,
    )

    store = _build_store(args, settings, all_instances)

    if args.mode == "weekly-autoinc":
        autoinc_collector = MySQLAutoIncCollector(
            allow_primary=args.allow_primary_autoinc,
            max_tables=args.autoinc_max_tables,
        )
        context.raw_findings.extend(autoinc_collector.collect(context))
    else:
        collectors = build_collectors(
            context,
            skip_direct=args.skip_direct,
            prom_client=MockPrometheusClient() if args.mock else None,
            direct_mysql_fetcher=mock_direct_fetcher if args.mock else None,
            include_sync_links=not args.mock,
        )
        for collector in collectors:
            context.raw_findings.extend(collector.collect(context))

        # Phase 2: on-demand PMM 3 QAN reconciliation, safety guard & slow SQL enrichment
        if not args.mock:
            from collectors.pmm_qan import run_pmm_enrichment
            context.raw_findings.extend(run_pmm_enrichment(context))

    finished_at = datetime.now()
    report = evaluate_inspection(context, store=store, finished_at=finished_at)
    report.report_url = compute_report_url(report, settings)

    output_dir = args.output_dir or Path((settings.get("report") or {}).get("output_dir", "reports"))
    write_html_report(report, context.instances_by_id, settings, output_dir=output_dir)

    store.save_run(report, context.param_snapshots)

    markdown_summary = render_markdown_summary(report, context.instances_by_id, settings)
    print(markdown_summary, end="")

    if not args.dry_run:
        send_notification(markdown_summary, report, settings)

    duration_sec = time.monotonic() - wall_start
    if args.heartbeat_file is not None or not args.dry_run:
        write_heartbeat(
            report,
            duration_sec=duration_sec,
            settings=settings,
            override_textfile=args.heartbeat_file,
        )

    return 0


def main() -> None:
    try:
        raise SystemExit(run())
    except Exception as exc:
        logging.getLogger("db_inspector").exception("Fatal error during inspection run: %s", exc)
        raise SystemExit(1)


if __name__ == "__main__":
    main()
