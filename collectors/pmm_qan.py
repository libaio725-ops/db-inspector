"""Phase 2 PMM 3 QAN collector/enricher with safety guards and graceful degradation."""

from __future__ import annotations

import logging
from datetime import timedelta
from typing import Any

from core.models import Finding, InspectContext
from core.pmm_client import PMMClient

logger = logging.getLogger(__name__)


def _check_unsafe_long_query_time(context: InspectContext) -> list[Finding]:
    """Ensure MySQL instances wired to PMM 3 QAN never use long_query_time=0 (or <0.1 on 5.7)."""
    findings: list[Finding] = []
    for inst in context.target_instances:
        if inst.engine not in ("mysql", "rds_mysql") or not inst.pmm_service_name:
            continue
        snap = context.param_snapshots.get(inst.id)
        if snap is None:
            continue
        raw_lqt = snap.params.get("long_query_time")
        if raw_lqt is None:
            continue
        try:
            lqt = float(raw_lqt)
        except ValueError:
            continue
        is_57 = inst.version.startswith("5.7")
        if lqt == 0.0:
            findings.append(
                Finding(
                    instance_id=inst.id,
                    engine=inst.engine,
                    biz=inst.biz,
                    severity="P1",
                    category="param",
                    rule_name="pmm_unsafe_long_query_time",
                    summary="核心库已接入 PMM QAN，但 `long_query_time=0`（严禁设为 0 以防高并发写盘/锁竞争风暴）",
                    metric_val=lqt,
                    source="pmm",
                    details={"long_query_time": lqt, "pmm_service_name": inst.pmm_service_name},
                )
            )
        elif is_57 and lqt < 0.1:
            findings.append(
                Finding(
                    instance_id=inst.id,
                    engine=inst.engine,
                    biz=inst.biz,
                    severity="P1",
                    category="param",
                    rule_name="pmm_unsafe_long_query_time",
                    summary=(
                        f"MySQL 5.7 已接入 PMM QAN，但 `long_query_time={lqt}` 过低"
                        "（建议设置为 0.5~1.0s）"
                    ),
                    metric_val=lqt,
                    source="pmm",
                    details={"long_query_time": lqt, "pmm_service_name": inst.pmm_service_name},
                )
            )
    return findings


def run_pmm_enrichment(
    context: InspectContext,
    client: PMMClient | None = None,
) -> list[Finding]:
    """Reconcile PMM 3 services, run QAN safety guard, and enrich slow_query_spike findings."""
    pmm_cfg = context.settings.get("pmm") or {}
    enabled = bool(pmm_cfg.get("enabled", False))
    findings = _check_unsafe_long_query_time(context)
    if not enabled and client is None:
        return findings

    pmm_targets = [
        inst
        for inst in context.target_instances
        if inst.engine in ("mysql", "rds_mysql") and inst.pmm_service_name
    ]
    if not pmm_targets:
        return findings

    pmm = client or PMMClient.from_settings(context.settings)
    if not pmm.base_url:
        return findings

    try:
        registered_services = pmm.list_mysql_services()
    except Exception as exc:
        logger.warning("PMM 3 server unreachable during inventory check: %s", exc)
        findings.append(
            Finding(
                instance_id="pmm3",
                engine="mysql",
                biz="platform",
                severity="INFO",
                category="meta",
                rule_name="pmm_api_unreachable",
                summary=f"PMM 3 API 暂不可达，已自动降级跳过 QAN 指纹富化：{exc}",
                source="pmm",
            )
        )
        return findings

    # 1. Service registration reconciliation
    registered_set: set[str] = set()
    for inst in pmm_targets:
        if inst.pmm_service_name not in registered_services:
            findings.append(
                Finding(
                    instance_id=inst.id,
                    engine=inst.engine,
                    biz=inst.biz,
                    severity="P1",
                    category="meta",
                    rule_name="pmm_service_unregistered",
                    summary=f"资产清单声明了 `pmm_service_name={inst.pmm_service_name}`，但 PMM 3 中未找到该服务",
                    source="pmm",
                    details={"pmm_service_name": inst.pmm_service_name},
                )
            )
        else:
            registered_set.add(inst.id)

    # 2. Enrich slow_query_spike findings with Top N QAN SQL fingerprints
    lookback_hours = float(pmm_cfg.get("lookback_hours", 12))
    top_n = int(pmm_cfg.get("top_n_queries", 3))
    always_enrich = bool(pmm_cfg.get("always_enrich_qan", False))
    end_time = context.started_at
    start_time = end_time - timedelta(hours=lookback_hours)

    by_id = context.instances_by_id
    for f in context.raw_findings:
        if f.instance_id not in registered_set:
            continue
        if not (f.rule_name == "slow_query_spike" or f.details.get("attach_qan_link") or always_enrich):
            continue
        inst = by_id.get(f.instance_id)
        if inst is None:
            continue
        try:
            top_queries = pmm.get_top_slow_queries(
                service_name=inst.pmm_service_name,
                start_time=start_time,
                end_time=end_time,
                limit=top_n,
            )
            if top_queries:
                f.details["qan_top_queries"] = [
                    {
                        "query_id": q.query_id,
                        "fingerprint": q.fingerprint,
                        "num_queries": q.num_queries,
                        "query_time_sum_sec": q.query_time_sum_sec,
                        "query_time_avg_ms": q.query_time_avg_ms,
                    }
                    for q in top_queries
                ]
        except Exception as exc:
            logger.warning("Failed to fetch PMM 3 QAN top queries for %s: %s", inst.id, exc)
            f.details["qan_enrich_error"] = str(exc)

    return findings
