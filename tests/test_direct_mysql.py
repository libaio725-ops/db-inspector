"""Tests for Channel B DirectMySQLCollector."""

from __future__ import annotations

from datetime import datetime

from collectors.direct_mysql import (
    DirectCheckRawData,
    DirectMySQLCollector,
    analyze_direct_data,
    parse_mysql_version,
    replication_status_sql,
)
from core.models import InspectContext, Instance


def _inst(inst_id: str, role: str = "primary", version: str = "8.0") -> Instance:
    return Instance(
        id=inst_id,
        engine="mysql",
        version=version,
        role=role,
        semi_sync=False,
        env="prod",
        biz="pay",
        host="10.0.0.10",
        port=3306,
        prom_mysql_instance="10.0.0.10:9104",
        prom_node_instance="10.0.0.10:9100",
    )


def test_version_parser_and_replication_sql_routing():
    assert parse_mysql_version("5.7.44-log") == (5, 7, 44)
    assert parse_mysql_version("8.0.21") == (8, 0, 21)
    assert parse_mysql_version("8.0.22-0ubuntu0.24.04.1") == (8, 0, 22)
    assert parse_mysql_version("8.4.3") == (8, 4, 3)

    assert replication_status_sql("5.7.44-log") == "SHOW SLAVE STATUS"
    assert replication_status_sql("8.0.21") == "SHOW SLAVE STATUS"
    assert replication_status_sql("8.0.22") == "SHOW REPLICA STATUS"
    assert replication_status_sql("8.4.3") == "SHOW REPLICA STATUS"


def test_role_drift_p0_vs_p1():
    replica = _inst("r1", role="replica")

    # No replication status + read_only=0 => suspected failover => P0
    findings_p0, _ = analyze_direct_data(
        replica,
        DirectCheckRawData(version="8.0.36", read_only=0, super_read_only=0, replica_statuses=[]),
    )
    assert any(f.rule_name == "role_drift" and f.severity == "P0" for f in findings_p0)

    # Active replication + read_only=0 => writable replica => P1
    findings_p1, _ = analyze_direct_data(
        replica,
        DirectCheckRawData(
            version="8.0.36",
            read_only=0,
            super_read_only=0,
            replica_statuses=[{"Replica_IO_Running": "Yes", "Replica_SQL_Running": "Yes"}],
        ),
    )
    assert any(f.rule_name == "role_drift" and f.severity == "P1" for f in findings_p1)


def test_long_trx_and_fault_isolation():
    ok_inst = _inst("ok-db")
    bad_inst = _inst("timeout-db")

    def fake_fetcher(inst: Instance, long_trx_p1_sec: int, always_fetch_replica: bool) -> DirectCheckRawData:
        if inst.id == "timeout-db":
            raise TimeoutError("timed out connecting")
        return DirectCheckRawData(
            version="5.7.44-log",
            read_only=0,
            super_read_only=0,
            variables={"sync_binlog": "1"},
            long_trx=[
                {
                    "trx_id": "123",
                    "duration_sec": 900,
                    "trx_rows_locked": 10,
                    "trx_rows_modified": 5,
                    "user": "app",
                    "host": "10.0.1.2:1234",
                    "db": "test",
                    "query_snippet": "SELECT * FROM t WHERE x < 10",
                }
            ],
        )

    ctx = InspectContext(
        run_id="r-direct",
        started_at=datetime.now(),
        all_instances=[ok_inst, bad_inst],
        target_instances=[ok_inst, bad_inst],
        sync_links=[],
        rules=[],
        baseline_vars={},
        settings={"direct_check": {"max_workers": 2, "long_trx_p1_sec": 600, "long_trx_p0_sec": 3600}},
    )
    findings = DirectMySQLCollector(fetcher=fake_fetcher).collect(ctx)

    rules_by_inst = {(f.instance_id, f.rule_name): f for f in findings}
    assert ("ok-db", "long_running_trx") in rules_by_inst
    assert ("timeout-db", "direct_connect_failed") in rules_by_inst
    assert "ok-db" in ctx.param_snapshots
