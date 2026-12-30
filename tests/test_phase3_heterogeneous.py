"""Unit tests for Phase 3 heterogeneous engine collectors and sync-link plugins."""

from __future__ import annotations

from datetime import datetime
from unittest.mock import MagicMock

from collectors.direct_mysql import DirectCheckRawData
from collectors.oracle_collector import OracleCollector, OracleDirectData
from collectors.prom_mysql import PrometheusClient
from collectors.rds_mysql_collector import RDSMySQLCollector
from collectors.registry import build_collectors
from collectors.sync_links_collector import SyncLinksCollector
from collectors.tidb_collector import TiDBCollector, TiDBDirectData
from core.models import InspectContext, Instance, ParamSnapshot, SyncLink
from core.store import check_param_baseline


class FakeProm(PrometheusClient):
    def __init__(self, responses: dict[str, list]) -> None:
        super().__init__("http://fake:9090")
        self._responses = responses

    def instant_query(self, promql: str) -> list:
        return self._responses.get(promql, [])


def _inst(inst_id: str, engine: str, lbl: str, biz: str = "core", **extra) -> Instance:
    return Instance(
        id=inst_id,
        engine=engine,
        version="",
        role="primary",
        semi_sync=False,
        env="prod",
        biz=biz,
        host="10.0.0.1",
        port=4000 if engine == "tidb" else (1521 if engine == "oracle" else 3306),
        prom_mysql_instance=lbl,
        prom_node_instance="",
        extra=extra,
    )


def test_tidb_collector_prom_and_direct_and_baseline():
    tidb = _inst("tidb-01", "tidb", "tidb-01:10080")
    prom = FakeProm(
        {
            "up": [{"metric": {"instance": "tidb-01:10080"}, "value": [0, "1"]}],
            "histogram_quantile(0.99, sum by (le, instance) (rate(tidb_server_handle_query_duration_seconds_bucket[5m])))": [
                {"metric": {"instance": "tidb-01:10080"}, "value": [0, "1.2"]}
            ],
            "tidb_server_connections": [{"metric": {"instance": "tidb-01:10080"}, "value": [0, "200"]}],
            "increase(tidb_executor_expensive_query_total[12h])": [
                {"metric": {"instance": "tidb-01:10080"}, "value": [0, "80"]}
            ],
        }
    )

    def fake_fetch(inst, min_sec):
        return TiDBDirectData(
            version="5.7.25-TiDB-v7.5.1",
            variables={"tidb_mem_quota_query": "134217728", "tidb_gc_life_time": "10m0s"},
            long_trx=[{"trx_id": "t1", "duration_sec": 700, "user": "app", "host": "10.0.1.1"}],
        )

    ctx = InspectContext("r", datetime.now(), [tidb], [tidb], [], [], {}, {})
    findings = TiDBCollector(prom_client=prom, fetcher=fake_fetch).collect(ctx)
    rules = {f.rule_name for f in findings}
    assert {"tidb_query_p99_high", "tidb_expensive_queries_12h", "tidb_long_running_trx"} == rules

    baseline_cfg = {"by_engine": {"tidb": {"tidb_mem_quota_query": {"min": 268435456}}}}
    base_findings = check_param_baseline(tidb, ctx.param_snapshots["tidb-01"], baseline_cfg)
    assert len(base_findings) == 1
    assert base_findings[0].details["param"] == "tidb_mem_quota_query"


def test_oracle_collector_prom_direct_fallback_and_baseline():
    ora = _inst("ora-01", "oracle", "ora-exp:9161", service_name="FREEPDB1")
    prom = FakeProm(
        {
            "oracledb_up": [{"metric": {"instance": "ora-exp:9161"}, "value": [0, "1"]}],
            "oracledb_tablespace_used_percent": [],
            '100 * oracledb_resource_current_utilization{resource_name=~"sessions|processes"} / clamp_min(oracledb_resource_limit_value{resource_name=~"sessions|processes"}, 1)': [
                {"metric": {"instance": "ora-exp:9161", "resource_name": "sessions"}, "value": [0, "80"]}
            ],
        }
    )

    def fake_ora(inst, min_sec):
        return OracleDirectData(
            instance_status="OPEN",
            version="23.5.0.24.07",
            parameters={"open_cursors": "200", "undo_retention": "900"},
            long_trx=[{"trx_id": "1.2.3", "duration_sec": 900, "user": "APP", "host": "host1"}],
            tablespaces=[{"tablespace": "USERS", "used_pct": 88.5}, {"tablespace": "TEMP", "used_pct": 99.0}],
        )

    ctx = InspectContext("r", datetime.now(), [ora], [ora], [], [], {}, {})
    findings = OracleCollector(prom_client=prom, fetcher=fake_ora).collect(ctx)
    by_rule = {f.rule_name: f for f in findings}
    assert by_rule["oracle_resource_high"].severity == "P1"
    assert by_rule["oracle_long_running_trx"].severity == "P1"
    assert by_rule["oracle_tablespace_high"].severity == "P0"
    assert "TEMP" not in by_rule["oracle_tablespace_high"].summary

    # Oracle baseline must NOT trigger MySQL global rules like sync_binlog
    baseline_cfg = {
        "global": {"sync_binlog": {"expected": "1"}},
        "by_engine": {"oracle": {"open_cursors": {"min": 300}}},
    }
    bf = check_param_baseline(ora, ctx.param_snapshots["ora-01"], baseline_cfg)
    assert [f.details["param"] for f in bf] == ["open_cursors"]


def test_rds_filters_internal_users_and_skips_super_read_only():
    rds = _inst("rds-01", "rds_mysql", "rds-01:9104")
    rds.role = "replica"
    prom = FakeProm(
        {
            "rds_cpu_usage_percent": [{"metric": {"instance": "rds-01:9104"}, "value": [0, "91"]}],
            "rds_disk_usage_percent": [],
            "rds_iops_usage_percent": [],
        }
    )

    def fake_fetch(inst, min_sec, always):
        return DirectCheckRawData(
            version="8.0.35",
            read_only=1,
            super_read_only=0,
            variables={"super_read_only": "OFF", "sync_binlog": "1"},
            long_trx=[{"trx_id": "1", "duration_sec": 999, "user": "rdsadmin", "host": "localhost"}],
        )

    ctx = InspectContext("r", datetime.now(), [rds], [rds], [], [], {}, {})
    findings = RDSMySQLCollector(prom_client=prom, fetcher=fake_fetch).collect(ctx)
    assert [f.rule_name for f in findings] == ["rds_cpu_high"]
    bf = check_param_baseline(rds, ctx.param_snapshots["rds-01"], {"by_role": {"replica": {"super_read_only": {"expected": "ON"}}}})
    assert bf == []


def test_sync_links_drainer_ogg_dts_and_registry():
    src = _inst("ora-01", "oracle", "ora:9161")
    dst = _inst("mysql-01", "mysql", "m:9104")
    links = [
        SyncLink("lnk-drainer", "drainer", "ora-01", "mysql-01", max_lag_p1_sec=30, max_lag_p0_sec=300, extra={"status_url": "http://d/status"}),
        SyncLink("lnk-ogg", "ogg", "ora-01", "mysql-01", max_lag_p1_sec=30, max_lag_p0_sec=300, extra={"rest_url": "http://ogg", "replicat_name": "REP_FIN"}),
        SyncLink("lnk-dts", "dts", "ora-01", "mysql-01", max_lag_p1_sec=30, max_lag_p0_sec=300, extra={"api_url": "http://dts/task"}),
    ]

    session = MagicMock()

    def fake_get(url, timeout=5):
        resp = MagicMock()
        resp.raise_for_status.return_value = None
        if "d/status" in url:
            resp.json.return_value = {"state": "normal", "checkpoint_lag_sec": 48}
        elif "REP_FIN" in url:
            resp.json.return_value = {"response": {"status": "ABENDED", "lastError": "OGG-01154 / ORA-00001"}}
        else:
            resp.json.return_value = {"status": "Synchronizing", "delay_sec": 380}
        return resp

    session.get.side_effect = fake_get
    ctx = InspectContext("r", datetime.now(), [src, dst], [src, dst], links, [], {}, {})
    findings = SyncLinksCollector(session=session).collect(ctx)
    by_rule = {f.rule_name: f for f in findings}
    assert by_rule["drainer_lag_high"].severity == "P1"
    assert by_rule["ogg_process_abnormal"].severity == "P0"
    assert "OGG-01154" in by_rule["ogg_process_abnormal"].summary
    assert by_rule["dts_lag_high"].severity == "P0"

    # Registry includes Oracle, MySQL, and SyncLinksCollector
    built = build_collectors(ctx, include_sync_links=True)
    names = [type(c).__name__ for c in built]
    assert "PromMySQLCollector" in names
    assert "DirectMySQLCollector" in names
    assert "OracleCollector" in names
    assert "SyncLinksCollector" in names
