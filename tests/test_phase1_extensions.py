"""Tests for Phase 1 closure extensions: consecutive counts, heartbeat table validation, weekly autoinc."""

from __future__ import annotations

from datetime import datetime

from collectors.direct_mysql import DirectCheckRawData, analyze_direct_data, validate_heartbeat_table
from collectors.mysql_autoinc import MySQLAutoIncCollector, analyze_autoinc_rows
from core.evaluator import evaluate_inspection
from core.models import Finding, InspectContext, Instance
from core.reporter import render_markdown_summary
from core.store import MemoryOpsStore


def _inst(inst_id: str, role: str = "replica", version: str = "5.7") -> Instance:
    return Instance(
        id=inst_id,
        engine="mysql",
        version=version,
        role=role,
        semi_sync=False,
        env="prod",
        biz="order",
        host="10.0.0.1",
        port=3306,
        prom_mysql_instance="10.0.0.1:9104",
        prom_node_instance="10.0.0.1:9100",
    )


def test_consecutive_counts_and_markdown_tag():
    store = MemoryOpsStore()
    inst = _inst("db-1")

    for expected_run in (1, 2, 3):
        ctx = InspectContext(
            run_id=f"r{expected_run}",
            started_at=datetime(2026, 12, 30, 9, expected_run),
            all_instances=[inst],
            target_instances=[inst],
            sync_links=[],
            rules=[],
            baseline_vars={},
            settings={},
            raw_findings=[
                Finding("db-1", "mysql", "order", "P1", "disk", "disk_usage_pct", "/data 80%"),
            ],
        )
        rep = evaluate_inspection(ctx, store)
        store.save_run(rep, {})
        md = render_markdown_summary(rep, ctx.instances_by_id, {})
        if expected_run == 1:
            assert "连续" not in md
        else:
            assert f"[连续 {expected_run} 次未恢复]" in md


def test_heartbeat_table_validation_and_lag_alert():
    assert validate_heartbeat_table("ops_meta.heartbeat") is True
    assert validate_heartbeat_table("ops_meta.hb; DROP TABLE x") is False
    assert validate_heartbeat_table("invalid_no_schema") is False

    inst = _inst("r1", role="replica")
    findings, _ = analyze_direct_data(
        inst,
        DirectCheckRawData(
            version="8.0.36",
            read_only=1,
            super_read_only=1,
            heartbeat_lags=[
                {"link_id": "lnk-1", "table": "ops_meta.heartbeat", "lag_sec": 45, "p1": 30, "p0": 300},
                {"link_id": "lnk-2", "table": "bad;sql", "error": "invalid table identifier"},
            ],
        ),
    )
    hb_findings = [f for f in findings if f.rule_name == "repl_heartbeat_lag"]
    assert len(hb_findings) == 2
    assert any(f.severity == "P1" and "45s" in f.summary for f in hb_findings)


def test_mysql_autoinc_skips_57_primary_and_circuit_breaks():
    p57 = _inst("p57", role="primary", version="5.7")
    r57 = _inst("r57", role="replica", version="5.7")
    big_r80 = _inst("big-r80", role="replica", version="8.0")

    def fake_fetcher(inst: Instance, max_tables: int):
        if inst.id == "big-r80":
            return 2500, []
        return 10, [
            {
                "TABLE_SCHEMA": "test_biz",
                "TABLE_NAME": "big_orders",
                "COLUMN_NAME": "id",
                "DATA_TYPE": "int",
                "COLUMN_TYPE": "int(11)",
                "AUTO_INCREMENT": 1_900_000_000,
            }
        ]

    ctx = InspectContext(
        run_id="autoinc-1",
        started_at=datetime.now(),
        all_instances=[p57, r57, big_r80],
        target_instances=[p57, r57, big_r80],
        sync_links=[],
        rules=[],
        baseline_vars={},
        settings={},
    )
    findings = MySQLAutoIncCollector(fetcher=fake_fetcher, allow_primary=True, max_tables=2000).collect(ctx)
    by_rule = {(f.instance_id, f.rule_name): f for f in findings}
    assert ("p57", "autoinc_skipped_57_primary") in by_rule
    assert ("big-r80", "autoinc_skipped_large_instance") in by_rule
    assert by_rule[("r57", "autoinc_usage_high")].severity == "P0"

    # Also verify unsigned int math doesn't false-positive at 1.9B (< 44.3%)
    unsigned_rows = [
        {
            "TABLE_SCHEMA": "s",
            "TABLE_NAME": "t",
            "COLUMN_NAME": "id",
            "DATA_TYPE": "int",
            "COLUMN_TYPE": "int unsigned",
            "AUTO_INCREMENT": 1_900_000_000,
        }
    ]
    assert analyze_autoinc_rows(r57, unsigned_rows) == []
