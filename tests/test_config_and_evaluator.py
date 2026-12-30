"""Tests for config loading, env expansion, .local.yaml override, and evaluator."""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

from core.config_loader import expand_env_vars, load_all_configs, resolve_secret
from core.evaluator import evaluate_inspection
from core.models import Finding, InspectContext, Instance, SilenceRule
from core.store import MemoryOpsStore


def _make_inst(inst_id: str, biz: str = "order", silences: list[SilenceRule] | None = None) -> Instance:
    return Instance(
        id=inst_id,
        engine="mysql",
        version="8.0",
        role="primary",
        semi_sync=False,
        env="prod",
        biz=biz,
        host="10.0.0.1",
        port=3306,
        prom_mysql_instance="10.0.0.1:9104",
        prom_node_instance="10.0.0.1:9100",
        silences=silences or [],
    )


def test_expand_env_vars_and_resolve_secret(monkeypatch):
    monkeypatch.setenv("TEST_PROM_URL", "http://prom.internal:9090")
    monkeypatch.setenv("TEST_SECRET", "s3cr3t")
    monkeypatch.delenv("TEST_MISSING", raising=False)

    expanded = expand_env_vars(
        {
            "url": "${TEST_PROM_URL:-http://127.0.0.1:9090}",
            "fallback": "${TEST_MISSING:-default_val}",
            "nested": ["${TEST_MISSING}"],
        }
    )
    assert expanded["url"] == "http://prom.internal:9090"
    assert expanded["fallback"] == "default_val"
    assert expanded["nested"] == [""]
    assert resolve_secret("env:TEST_SECRET") == "s3cr3t"
    assert resolve_secret("env:TEST_MISSING", "fb") == "fb"


def test_local_yaml_precedence(tmp_path: Path):
    base_dir = tmp_path / "config"
    base_dir.mkdir()
    (base_dir / "settings.yaml").write_text("prometheus:\n  base_url: http://base:9090\n", encoding="utf-8")
    (base_dir / "settings.local.yaml").write_text("prometheus:\n  base_url: http://local:9090\n", encoding="utf-8")
    (base_dir / "instances.yaml").write_text(
        "instances:\n  - id: db-1\n    host: 10.0.0.1\n",
        encoding="utf-8",
    )
    (base_dir / "sync_links.yaml").write_text("sync_links: []\n", encoding="utf-8")
    (base_dir / "rules.yaml").write_text("rules: []\n", encoding="utf-8")
    (base_dir / "baseline_vars.yaml").write_text("global: {}\n", encoding="utf-8")

    settings, instances, _, _, _ = load_all_configs(base_dir)
    assert settings["prometheus"]["base_url"] == "http://local:9090"
    assert [i.id for i in instances] == ["db-1"]


def test_silences_active_vs_expired_and_dedup():
    active_silence = SilenceRule(rule="aborted_connects_12h", reason="known test", expires_at=date(2027, 1, 10))
    expired_silence = SilenceRule(rule="slow_query_spike", reason="old campaign", expires_at=date(2026, 12, 1))
    inst1 = _make_inst("db-1", silences=[active_silence, expired_silence])
    inst2 = _make_inst("db-2")

    ctx = InspectContext(
        run_id="test_run",
        started_at=datetime(2026, 12, 30, 9, 0),
        all_instances=[inst1, inst2],
        target_instances=[inst1, inst2],
        sync_links=[],
        rules=[],
        baseline_vars={},
        settings={},
        raw_findings=[
            Finding("db-1", "mysql", "order", "P1", "conn", "aborted_connects_12h", "aborted"),
            Finding("db-1", "mysql", "order", "P1", "slow", "slow_query_spike", "slow"),
            Finding("db-2", "mysql", "order", "P0", "repl", "repl_thread_stopped", "stopped"),
            Finding("db-2", "mysql", "order", "P0", "repl", "repl_error_detail", "SQL_Error: dup key"),
        ],
    )

    report = evaluate_inspection(ctx, MemoryOpsStore(), finished_at=datetime(2026, 12, 30, 9, 0), today=date(2026, 12, 30))

    # db-2 replication alert deduplicated to the richer repl_error_detail finding
    assert report.p0_count == 1
    assert [f.rule_name for f in report.p0_findings] == ["repl_error_detail"]
    assert "repl_thread_stopped" in report.p0_findings[0].details.get("correlated_rules", [])

    # active silence suppresses aborted_connects_12h; expired silence does NOT suppress slow_query_spike
    assert report.silenced_count == 1
    assert report.p1_count == 1
    assert [f.rule_name for f in report.p1_findings] == ["slow_query_spike"]
    assert len(report.expired_silences) == 1
    assert report.expired_silences[0][1].rule == "slow_query_spike"
    assert report.healthy_count == 0
