"""Built-in mock Prometheus, Direct MySQL, and ops DB snapshot fixtures for --dry-run --mock."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from collectors.direct_mysql import DirectCheckRawData
from collectors.prom_mysql import PrometheusClient
from core.models import Instance, ParamSnapshot
from core.store import MemoryOpsStore


def _healthy_vars(version: str = "8.0", role: str = "primary") -> dict[str, str]:
    iso_key = "tx_isolation" if version.startswith("5.7") else "transaction_isolation"
    base = {
        "read_only": "ON" if role == "replica" else "OFF",
        "super_read_only": "ON" if role == "replica" else "OFF",
        "sync_binlog": "1",
        "innodb_flush_log_at_trx_commit": "1",
        "binlog_format": "ROW",
        "gtid_mode": "ON",
        "enforce_gtid_consistency": "ON",
        "max_connections": "2000",
        "long_query_time": "1.0",
        "innodb_lock_wait_timeout": "50",
        iso_key: "REPEATABLE-READ",
    }
    return base


class MockPrometheusClient(PrometheusClient):
    """Returns realistic Instant Query results matching the sample config/instances.yaml."""

    def __init__(self) -> None:
        super().__init__(base_url="http://mock-prometheus:9090")

    def instant_query(self, promql: str) -> list[dict[str, Any]]:
        now = 1798621200
        q = promql.strip()

        if q == "mysql_up":
            # wms-mysql-05-r1 (10.10.6.12:9104) is intentionally missing; 10.10.8.99:9104 is a ghost instance.
            labels = [
                "10.10.1.11:9104",
                "10.10.1.12:9104",
                "10.10.2.11:9104",
                "10.10.2.12:9104",
                "10.10.4.11:9104",
                "10.10.3.11:9104",
                "10.10.5.11:9104",
                "10.10.8.99:9104",
            ]
            return [{"metric": {"instance": lbl}, "value": [now, "1"]} for lbl in labels]

        if "node_filesystem_avail_bytes" in q and "predict_linear" in q:
            return [
                {
                    "metric": {"instance": "10.10.1.11:9100", "mountpoint": "/data/mysql"},
                    "value": [now, "-52428800000"],
                }
            ]

        if "100 * (1 - node_filesystem_avail_bytes" in q:
            return [
                {
                    "metric": {"instance": "10.10.1.11:9100", "mountpoint": "/"},
                    "value": [now, "34.2"],
                },
                {
                    "metric": {"instance": "10.10.1.11:9100", "mountpoint": "/data/mysql"},
                    "value": [now, "66.0"],
                },
            ]

        if "aborted_connects" in q:
            return [
                {
                    "metric": {"instance": "10.10.1.11:9104"},
                    "value": [now, "185"],
                }
            ]

        if "slow_queries" in q:
            return [
                {
                    "metric": {"instance": "10.10.4.11:9104"},
                    "value": [now, "3.4"],
                }
            ]

        if "trx_rseg_history_len" in q:
            return [
                {
                    "metric": {"instance": "10.10.5.11:9104"},
                    "value": [now, "245000"],
                }
            ]

        return []


def mock_direct_fetcher(
    inst: Instance,
    long_trx_p1_sec: int,
    always_fetch_replica: bool,
) -> DirectCheckRawData:
    variables = _healthy_vars(inst.version, inst.role)
    version_str = "5.7.44-log" if inst.version.startswith("5.7") else "8.0.36"

    # pay-mysql-02-r1: simulated failover without inventory update (P0 role drift)
    if inst.id == "pay-mysql-02-r1":
        variables["read_only"] = "OFF"
        variables["super_read_only"] = "OFF"
        return DirectCheckRawData(
            version=version_str,
            read_only=0,
            super_read_only=0,
            variables=variables,
            long_trx=[],
            replica_statuses=[],
        )

    # user-mysql-03-m: sync_binlog changed from 1 -> 0 (triggers baseline + day-over-day diff)
    if inst.id == "user-mysql-03-m":
        variables["sync_binlog"] = "0"
        return DirectCheckRawData(
            version=version_str,
            read_only=0,
            super_read_only=0,
            variables=variables,
            long_trx=[],
            replica_statuses=[],
        )

    # erp-mysql-01-m: 1,380s long transaction with angle brackets to demonstrate HTML escaping
    if inst.id == "erp-mysql-01-m":
        return DirectCheckRawData(
            version=version_str,
            read_only=0,
            super_read_only=0,
            variables=variables,
            long_trx=[
                {
                    "trx_id": "98124055",
                    "duration_sec": 1380,
                    "trx_rows_locked": 42,
                    "trx_rows_modified": 18,
                    "user": "erp_batch",
                    "host": "10.20.3.18:54210",
                    "db": "erp_core",
                    "query_snippet": "UPDATE orders SET status='ARCHIVE' WHERE created_at < '2026-01-01' AND amount > 0",
                }
            ],
            replica_statuses=[],
        )

    # Healthy replica status
    replica_statuses = []
    if inst.role == "replica":
        if inst.version.startswith("5.7"):
            replica_statuses = [
                {
                    "Slave_IO_Running": "Yes",
                    "Slave_SQL_Running": "Yes",
                    "Seconds_Behind_Master": 0,
                    "Last_IO_Error": "",
                    "Last_SQL_Error": "",
                }
            ]
        else:
            replica_statuses = [
                {
                    "Replica_IO_Running": "Yes",
                    "Replica_SQL_Running": "Yes",
                    "Seconds_Behind_Source": 0,
                    "Last_IO_Error": "",
                    "Last_SQL_Error": "",
                }
            ]

    return DirectCheckRawData(
        version=version_str,
        read_only=1 if inst.role == "replica" else 0,
        super_read_only=1 if inst.role == "replica" else 0,
        variables=variables,
        long_trx=[],
        replica_statuses=replica_statuses,
    )


def build_mock_store(instances: list[Instance]) -> MemoryOpsStore:
    """Seed previous-run snapshots so user-mysql-03-m shows sync_binlog: 1 -> 0 diff."""
    prev_time = datetime.now() - timedelta(hours=16)
    initial: dict[str, ParamSnapshot] = {}
    for inst in instances:
        initial[inst.id] = ParamSnapshot.from_dict(
            inst.id,
            _healthy_vars(inst.version, inst.role),
            collected_at=prev_time,
        )
    return MemoryOpsStore(initial_snapshots=initial)
