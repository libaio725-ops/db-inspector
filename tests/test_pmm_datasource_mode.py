"""Tests for dual-mode monitoring datasource: standalone Prometheus vs pure PMM."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import threading
import urllib.request
from typing import Any

import pytest

from collectors.prom_mysql import PrometheusClient, PromMySQLCollector
from core.models import InspectContext, Instance, PromRule
import scripts.mysql_cgroup_exporter as cgroup_exporter


class _FakePromClient(PrometheusClient):
    def __init__(self, responses: dict[str, list[dict[str, Any]]]) -> None:
        super().__init__(base_url="http://fake-prom")
        self.responses = responses
        self.queries: list[str] = []

    def instant_query(self, promql: str) -> list[dict[str, Any]]:
        self.queries.append(promql)
        return self.responses.get(promql, [])


def _make_instance(
    inst_id: str,
    prom_mysql: str,
    prom_node: str,
    pmm_service: str = "",
    pmm_node: str = "",
    systemd_unit: str = "",
) -> Instance:
    extra = {"pmm_node_name": pmm_node} if pmm_node else {}
    return Instance(
        id=inst_id,
        engine="mysql",
        version="8.0.46",
        role="primary",
        semi_sync=False,
        env="prod",
        biz="pay",
        host="10.0.0.10",
        port=3306,
        prom_mysql_instance=prom_mysql,
        prom_node_instance=prom_node,
        pmm_service_name=pmm_service,
        systemd_unit=systemd_unit,
        extra=extra,
    )


def _make_context(
    instances: list[Instance],
    rules: list[PromRule],
    settings: dict[str, Any],
) -> InspectContext:
    return InspectContext(
        run_id="test-dual-mode",
        started_at=datetime.now(timezone.utc),
        all_instances=instances,
        target_instances=instances,
        sync_links=[],
        rules=rules,
        baseline_vars={},
        settings=settings,
    )


def test_from_settings_standalone_mode(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PROM_TOKEN", "tok-123")
    client = PrometheusClient.from_settings(
        {
            "prometheus": {
                "mode": "standalone",
                "base_url": "http://prom.internal:9090/",
                "timeout_sec": 7,
                "bearer_token_ref": "env:PROM_TOKEN",
            }
        }
    )
    assert client.base_url == "http://prom.internal:9090"
    assert client.auth_mode == "bearer"
    assert client.bearer_token == "tok-123"
    assert client.verify_tls is True
    assert client.timeout_sec == 7


def test_from_settings_pmm_mode_derives_url_and_auth(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PMM_PWD", "secret-pass")
    client = PrometheusClient.from_settings(
        {
            "prometheus": {
                "mode": "pmm",
                "base_url": "http://127.0.0.1:9090",  # default placeholder -> falls back to pmm.base_url
            },
            "pmm": {
                "enabled": True,
                "base_url": "https://pmm.internal:8443/",
                "auth_mode": "basic",
                "user": "admin",
                "password_ref": "env:PMM_PWD",
                "verify_tls": False,
                "timeout_sec": 12,
            },
        }
    )
    assert client.base_url == "https://pmm.internal:8443/prometheus"
    assert client.auth_mode == "basic"
    assert client.user == "admin"
    assert client.password == "secret-pass"
    assert client.verify_tls is False
    assert client.timeout_sec == 12


def test_from_settings_pmm_mode_respects_explicit_prom_url() -> None:
    client = PrometheusClient.from_settings(
        {
            "prometheus": {
                "mode": "pmm",
                "base_url": "https://custom-vm.internal/select/0/prometheus/",
                "verify_tls": True,
            },
            "pmm": {
                "base_url": "https://pmm.internal",
                "verify_tls": False,
            },
        }
    )
    assert client.base_url == "https://custom-vm.internal/select/0/prometheus"
    assert client.verify_tls is True


def test_collector_pmm_mode_dedups_and_matches_service_and_node_name() -> None:
    inst_ok = _make_instance(
        "pay-mysql80-m",
        prom_mysql="10.0.0.10:9104",
        prom_node="10.0.0.10:9100",
        pmm_service="pay-mysql80-m",
        pmm_node="node-pay-01",
        systemd_unit="mysqld@3306.service",
    )
    inst_missing = _make_instance(
        "order-mysql57-m",
        prom_mysql="10.0.0.11:9104",
        prom_node="10.0.0.11:9100",
        pmm_service="order-mysql57-m",
        pmm_node="node-order-01",
    )

    conn_rule = PromRule(
        name="conn_usage_pct",
        category="conn",
        title="连接使用率",
        target="mysql",
        promql="mysql_conn_pct",
        op=">",
        p1=70,
        p0=90,
        unit="%",
    )
    host_cpu_rule = PromRule(
        name="host_cpu_peak_12h",
        category="host",
        title="主机 CPU 峰值",
        target="node",
        promql="host_cpu_pct",
        op=">",
        p1=85,
        unit="%",
    )
    cgroup_oom_rule = PromRule(
        name="cgroup_oom_kill_12h",
        category="cgroup",
        title="MySQL cgroup OOMKill",
        target="node",
        promql="cgroup_oom_total",
        mode="boolean_match",
        severity="P0",
        match_unit=True,
    )

    fake = _FakePromClient(
        {
            # Multi-resolution PMM series (_hr / _mr / _lr) with UUID instance labels
            "mysql_up": [
                {"metric": {"instance": "agent-uuid-1", "service_name": "pay-mysql80-m", "job": "mysql_hr"}, "value": [1, "0"]},
                {"metric": {"instance": "agent-uuid-1", "service_name": "pay-mysql80-m", "job": "mysql_mr"}, "value": [1, "1"]},
                {"metric": {"instance": "agent-uuid-1", "service_name": "pay-mysql80-m", "job": "mysql_lr"}, "value": [1, "1"]},
                {"metric": {"instance": "agent-uuid-ghost", "service_name": "ghost-mysql"}, "value": [1, "1"]},
            ],
            "mysql_conn_pct": [
                {"metric": {"instance": "agent-uuid-1", "service_name": "pay-mysql80-m"}, "value": [1, "82"]},
            ],
            "host_cpu_pct": [
                {"metric": {"instance": "node-uuid-1", "node_name": "node-pay-01"}, "value": [1, "93"]},
            ],
            "cgroup_oom_total": [
                {"metric": {"instance": "node-uuid-1", "node_name": "node-pay-01", "unit": "mysqld@3307.service"}, "value": [1, "1"]},
                {"metric": {"instance": "node-uuid-1", "node_name": "node-pay-01", "unit": "mysqld@3306.service"}, "value": [1, "2"]},
            ],
        }
    )

    ctx = _make_context(
        instances=[inst_ok, inst_missing],
        rules=[conn_rule, host_cpu_rule, cgroup_oom_rule],
        settings={"prometheus": {"mode": "pmm"}},
    )
    findings = PromMySQLCollector(client=fake).collect(ctx)

    # Deduplicated: pay-mysql80-m is healthy (max(0,1,1)=1), not marked down
    assert "pay-mysql80-m" not in ctx.down_instance_ids
    assert ctx.reconciliation.missing_in_prom == ["order-mysql57-m"]
    assert ctx.reconciliation.ghost_in_prom == ["ghost-mysql"]

    by_rule = {f.rule_name: f for f in findings}
    assert set(by_rule.keys()) == {"conn_usage_pct", "host_cpu_peak_12h", "cgroup_oom_kill_12h"}
    assert by_rule["conn_usage_pct"].instance_id == "pay-mysql80-m"
    assert by_rule["conn_usage_pct"].severity == "P1"
    assert by_rule["host_cpu_peak_12h"].instance_id == "pay-mysql80-m"
    assert by_rule["host_cpu_peak_12h"].metric_val == 93.0
    assert by_rule["cgroup_oom_kill_12h"].severity == "P0"
    assert by_rule["cgroup_oom_kill_12h"].details["systemd_unit"] == "mysqld@3306.service"


def test_collector_standalone_mode_unchanged() -> None:
    inst = _make_instance(
        "order-mysql57-m",
        prom_mysql="10.0.0.20:9104",
        prom_node="10.0.0.20:9100",
        pmm_service="order-pmm-svc",
        pmm_node="node-pmm-20",
    )
    conn_rule = PromRule(
        name="conn_usage_pct",
        category="conn",
        title="连接使用率",
        target="mysql",
        promql="mysql_conn_pct",
        op=">",
        p1=70,
        unit="%",
    )
    fake = _FakePromClient(
        {
            "mysql_up": [
                {"metric": {"instance": "10.0.0.20:9104", "service_name": "other"}, "value": [1, "1"]},
            ],
            "mysql_conn_pct": [
                {"metric": {"instance": "10.0.0.20:9104"}, "value": [1, "75"]},
                # Should be ignored in standalone mode even though service_name matches
                {"metric": {"instance": "agent-uuid", "service_name": "order-pmm-svc"}, "value": [1, "99"]},
            ],
        }
    )
    ctx = _make_context(
        instances=[inst],
        rules=[conn_rule],
        settings={"prometheus": {"mode": "standalone"}},
    )
    findings = PromMySQLCollector(client=fake).collect(ctx)
    assert ctx.reconciliation.missing_in_prom == []
    assert ctx.reconciliation.ghost_in_prom == []
    assert len(findings) == 1
    assert findings[0].metric_val == 75.0


def test_cgroup_exporter_parse_listen_addr() -> None:
    assert cgroup_exporter._parse_listen_addr("127.0.0.1:9205") == ("127.0.0.1", 9205)
    assert cgroup_exporter._parse_listen_addr(":9205") == ("0.0.0.0", 9205)
    assert cgroup_exporter._parse_listen_addr("[::1]:9205") == ("::1", 9205)
    with pytest.raises(ValueError):
        cgroup_exporter._parse_listen_addr("127.0.0.1")
    with pytest.raises(ValueError):
        cgroup_exporter._parse_listen_addr("127.0.0.1:70000")


def test_cgroup_exporter_http_metrics_endpoint(tmp_path: Path) -> None:
    from http.server import BaseHTTPRequestHandler, HTTPServer

    # Create a minimal fake cgroup v1 hierarchy
    mem_dir = tmp_path / "memory" / "system.slice" / "mysqld@3306.service"
    mem_dir.mkdir(parents=True)
    (mem_dir / "memory.limit_in_bytes").write_text("4294967296\n", encoding="utf-8")
    (mem_dir / "memory.usage_in_bytes").write_text("104857600\n", encoding="utf-8")
    (mem_dir / "memory.stat").write_text("total_rss 52428800\ntotal_inactive_file 1048576\n", encoding="utf-8")
    (mem_dir / "memory.oom_control").write_text("under_oom 0\noom_kill 1\n", encoding="utf-8")

    # Smoke-test the HTTP server helper on an ephemeral port via monkeypatched HTTPServer bind
    created: list[HTTPServer] = []
    real_http_server = cgroup_exporter.HTTPServer

    def _capture_server(server_address: tuple[str, int], handler_cls: type[BaseHTTPRequestHandler]) -> HTTPServer:
        srv = real_http_server(("127.0.0.1", 0), handler_cls)
        created.append(srv)
        return srv

    old_cls = cgroup_exporter.HTTPServer
    cgroup_exporter.HTTPServer = _capture_server  # type: ignore[assignment]
    t = threading.Thread(
        target=cgroup_exporter._serve_http,
        kwargs={
            "listen_addr": "127.0.0.1:9205",
            "units": ["mysqld@3306.service"],
            "unit_glob": "mysqld*.service",
            "cgroup_root": str(tmp_path),
            "sys_block_dir": str(tmp_path / "block"),
            "dmesg_file": None,
            "overrides": {"mysqld@3306.service": "system.slice/mysqld@3306.service"},
        },
        daemon=True,
    )
    try:
        t.start()
        import time

        deadline = time.time() + 3.0
        while not created and time.time() < deadline:
            time.sleep(0.02)
        assert created, "HTTP server failed to start"
        port = created[0].server_address[1]

        with urllib.request.urlopen(f"http://127.0.0.1:{port}/healthz", timeout=3) as resp:
            assert resp.status == 200
            assert resp.read() == b"ok\n"

        with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=3) as resp:
            assert resp.status == 200
            text = resp.read().decode("utf-8")
            assert 'mysql_cgroup_memory_limit_bytes{unit="mysqld@3306.service"} 4294967296' in text
            assert 'mysql_cgroup_oom_kills_total{unit="mysqld@3306.service"} 1' in text
    finally:
        if created:
            created[0].shutdown()
        cgroup_exporter.HTTPServer = old_cls  # type: ignore[assignment]
        t.join(timeout=2.0)
