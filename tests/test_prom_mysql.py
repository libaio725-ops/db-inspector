"""Tests for Channel A PromMySQLCollector."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from collectors.prom_mysql import PromMySQLCollector, PrometheusClient, match_longest_mount_sample
from core.models import InspectContext, Instance, PromRule, SyncLink


class FakePromClient(PrometheusClient):
    def __init__(self, responses: dict[str, list[dict[str, Any]]]) -> None:
        super().__init__(base_url="http://fake:9090")
        self._responses = responses

    def instant_query(self, promql: str) -> list[dict[str, Any]]:
        return self._responses.get(promql, [])


def _inst(
    inst_id: str,
    role: str = "primary",
    biz: str = "order",
    mysql_lbl: str = "10.0.0.1:9104",
    node_lbl: str = "10.0.0.1:9100",
    data_mount: str = "/data/mysql",
    pmm: str = "",
) -> Instance:
    return Instance(
        id=inst_id,
        engine="mysql",
        version="8.0",
        role=role,
        semi_sync=False,
        env="prod",
        biz=biz,
        host=mysql_lbl.split(":")[0],
        port=int(mysql_lbl.split(":")[1]),
        prom_mysql_instance=mysql_lbl,
        prom_node_instance=node_lbl,
        data_mount=data_mount,
        pmm_service_name=pmm,
    )


def test_longest_mount_prefix_respects_path_boundaries():
    samples = [
        {"metric": {"mountpoint": "/"}, "value": [0, "20"]},
        {"metric": {"mountpoint": "/data"}, "value": [0, "78"]},
        {"metric": {"mountpoint": "/data2"}, "value": [0, "99"]},
    ]
    matched = match_longest_mount_sample("/data/mysql", samples)
    assert matched is not None
    assert matched["metric"]["mountpoint"] == "/data"

    # /data2 must NOT match /data/mysql; /data2/sub matches /data2
    matched2 = match_longest_mount_sample("/data2/sub", samples)
    assert matched2 is not None
    assert matched2["metric"]["mountpoint"] == "/data2"


def test_shared_node_exporter_and_sync_link_override_and_qan_flag():
    i1 = _inst("db-a", role="primary", mysql_lbl="10.0.0.1:9104", node_lbl="10.0.0.1:9100", data_mount="/data/a")
    i2 = _inst("db-b", role="replica", mysql_lbl="10.0.0.1:9105", node_lbl="10.0.0.1:9100", data_mount="/data/b", pmm="db-b")
    link = SyncLink(id="lnk-1", type="mysql_repl", source_id="db-a", target_id="db-b", max_lag_p1_sec=10, max_lag_p0_sec=20)

    rules = [
        PromRule(
            name="disk_usage_pct",
            category="disk",
            title="disk",
            target="node",
            mount_filter="data_mount",
            promql="disk_q",
            p1=75,
            p0=85,
        ),
        PromRule(
            name="repl_lag_peak_12h",
            category="repl",
            title="lag",
            target="mysql",
            only_roles=["replica"],
            use_sync_link_thresholds=True,
            promql="lag_q",
            p1=30,
            p0=300,
        ),
        PromRule(
            name="slow_query_spike",
            category="slow",
            title="slow",
            target="mysql",
            attach_qan_link=True,
            promql="slow_q",
            op=">=",
            p1=2.0,
        ),
    ]

    client = FakePromClient(
        {
            "mysql_up": [
                {"metric": {"instance": "10.0.0.1:9104"}, "value": [0, "1"]},
                {"metric": {"instance": "10.0.0.1:9105"}, "value": [0, "1"]},
                {"metric": {"instance": "10.0.9.9:9104"}, "value": [0, "1"]},  # ghost
            ],
            "disk_q": [
                {"metric": {"instance": "10.0.0.1:9100", "mountpoint": "/data"}, "value": [0, "80"]},
            ],
            "lag_q": [
                {"metric": {"instance": "10.0.0.1:9105"}, "value": [0, "25"]},  # P0 under sync_link override (20s)
            ],
            "slow_q": [
                {"metric": {"instance": "10.0.0.1:9105"}, "value": [0, "3.1"]},
            ],
        }
    )

    ctx = InspectContext(
        run_id="r1",
        started_at=datetime.now(),
        all_instances=[i1, i2],
        target_instances=[i1, i2],
        sync_links=[link],
        rules=rules,
        baseline_vars={},
        settings={},
        is_partial_filter=False,
    )
    findings = PromMySQLCollector(client=client).collect(ctx)

    # Both instances sharing node_exporter received disk findings
    disk_ids = sorted(f.instance_id for f in findings if f.rule_name == "disk_usage_pct")
    assert disk_ids == ["db-a", "db-b"]

    # sync_link lowered P0 lag threshold to 20s so 25s triggers P0
    lag_finding = next(f for f in findings if f.rule_name == "repl_lag_peak_12h")
    assert lag_finding.severity == "P0"

    slow_finding = next(f for f in findings if f.rule_name == "slow_query_spike")
    assert slow_finding.details.get("attach_qan_link") is True

    assert ctx.reconciliation.ghost_in_prom == ["10.0.9.9:9104"]


def test_partial_filter_skips_ghost_instance_reconciliation():
    i1 = _inst("db-order", biz="order", mysql_lbl="10.0.0.1:9104")
    i2 = _inst("db-pay", biz="pay", mysql_lbl="10.0.0.2:9104")

    client = FakePromClient(
        {
            "mysql_up": [
                {"metric": {"instance": "10.0.0.1:9104"}, "value": [0, "1"]},
                {"metric": {"instance": "10.0.0.2:9104"}, "value": [0, "1"]},
                {"metric": {"instance": "10.0.9.9:9104"}, "value": [0, "1"]},
            ],
        }
    )
    ctx = InspectContext(
        run_id="r2",
        started_at=datetime.now(),
        all_instances=[i1, i2],
        target_instances=[i1],
        sync_links=[],
        rules=[],
        baseline_vars={},
        settings={},
        is_partial_filter=True,
    )
    PromMySQLCollector(client=client).collect(ctx)
    assert ctx.reconciliation.ghost_in_prom == []
    assert ctx.reconciliation.missing_in_prom == []
