"""Unit tests for Phase 2 PMM 3 QAN integration."""

from __future__ import annotations

from datetime import datetime

from collectors.pmm_qan import run_pmm_enrichment
from core.models import Finding, InspectContext, Instance, ParamSnapshot
from core.pmm_client import PMMClient, QANQueryStat


class FakePMMClient(PMMClient):
    def __init__(self, services: set[str], queries: list[QANQueryStat], fail: bool = False) -> None:
        super().__init__(base_url="https://pmm.test:8443")
        self._services = services
        self._queries = queries
        self._fail = fail

    def list_mysql_services(self) -> set[str]:
        if self._fail:
            raise ConnectionError("pmm unreachable")
        return self._services

    def get_top_slow_queries(self, service_name: str, start_time: datetime, end_time: datetime, limit: int = 3):
        return self._queries[:limit]


def _inst(inst_id: str, version: str = "5.7", pmm_svc: str = "") -> Instance:
    return Instance(
        id=inst_id,
        engine="mysql",
        version=version,
        role="primary",
        semi_sync=False,
        env="prod",
        biz="order",
        host="10.0.0.1",
        port=3306,
        prom_mysql_instance="10.0.0.1:9104",
        prom_node_instance="10.0.0.1:9100",
        pmm_service_name=pmm_svc,
    )


def test_pmm_reconciliation_safety_guard_and_enrichment():
    i_ok = _inst("order-57", version="5.7", pmm_svc="order-57")
    i_missing = _inst("pay-80", version="8.0", pmm_svc="pay-80-missing")

    slow_finding = Finding(
        instance_id="order-57",
        engine="mysql",
        biz="order",
        severity="P1",
        category="slow",
        rule_name="slow_query_spike",
        summary="slow spike",
        details={"attach_qan_link": True},
    )
    ctx = InspectContext(
        run_id="pmm-r1",
        started_at=datetime(2026, 12, 30, 10, 0),
        all_instances=[i_ok, i_missing],
        target_instances=[i_ok, i_missing],
        sync_links=[],
        rules=[],
        baseline_vars={},
        settings={"pmm": {"enabled": True, "lookback_hours": 2, "top_n_queries": 2}},
        param_snapshots={
            "order-57": ParamSnapshot.from_dict("order-57", {"long_query_time": "0.0"}),
            "pay-80": ParamSnapshot.from_dict("pay-80", {"long_query_time": "1.0"}),
        },
        raw_findings=[slow_finding],
    )

    fake_pmm = FakePMMClient(
        services={"order-57"},
        queries=[
            QANQueryStat("qid-1", "SELECT * FROM orders WHERE id = ?", 120, 48.5, 404.17),
            QANQueryStat("qid-2", "SELECT SLEEP(?)", 16, 1.0, 62.5),
        ],
    )
    findings = run_pmm_enrichment(ctx, client=fake_pmm)
    by_key = {(f.instance_id, f.rule_name): f for f in findings}

    assert ("order-57", "pmm_unsafe_long_query_time") in by_key
    assert ("pay-80", "pmm_service_unregistered") in by_key
    assert len(slow_finding.details["qan_top_queries"]) == 2
    assert slow_finding.details["qan_top_queries"][0]["query_id"] == "qid-1"


def test_pmm_graceful_degradation():
    inst = _inst("order-57", pmm_svc="order-57")
    ctx = InspectContext(
        run_id="pmm-down",
        started_at=datetime(2026, 12, 30, 10, 0),
        all_instances=[inst],
        target_instances=[inst],
        sync_links=[],
        rules=[],
        baseline_vars={},
        settings={"pmm": {"enabled": True}},
    )
    findings = run_pmm_enrichment(ctx, client=FakePMMClient(set(), [], fail=True))
    assert len(findings) == 1
    assert findings[0].rule_name == "pmm_api_unreachable"
    assert findings[0].severity == "INFO"


def test_pmm3_parse_qan_report_skips_total_and_nan():
    payload = {
        "total_rows": 2,
        "rows": [
            {
                "fingerprint": "TOTAL",
                "num_queries": 100,
                "metrics": {"query_time": {"stats": {"sum": 5.0, "avg": 0.05}}},
            },
            {
                "metrics": {
                    "num_queries": {"stats": {}},
                    "query_time": {"stats": {"p99": "NaN", "avg": "NaN"}},
                }
            },
            {
                "rank": 1,
                "dimension": "abc123def",
                "fingerprint": "SELECT * FROM payments WHERE id = ?",
                "num_queries": 36,
                "metrics": {
                    "num_queries": {"stats": {"sum": 36}},
                    "query_time": {"stats": {"sum": 1.8, "avg": 0.05}},
                },
            },
        ],
    }
    stats = PMMClient._parse_qan_rows(payload)
    assert len(stats) == 1
    assert stats[0].query_id == "abc123def"
    assert stats[0].num_queries == 36
    assert stats[0].query_time_sum_sec == 1.8
    assert stats[0].query_time_avg_ms == 50.0
