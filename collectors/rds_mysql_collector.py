"""Phase 3 Cloud RDS MySQL collector (cloud Prometheus metrics + RDS-safe direct SQL)."""

from __future__ import annotations

import logging
import math
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any

from collectors.base import BaseCollector
from collectors.direct_mysql import DirectFetcher, _fetch_real_mysql_data, analyze_direct_data
from collectors.prom_mysql import PrometheusClient
from core.config_loader import resolve_secret
from core.models import Finding, InspectContext, Instance

logger = logging.getLogger(__name__)

_RDS_INTERNAL_USERS = {"rdsadmin", "aliyun_root", "aurora", "event_scheduler", "rdsrepladmin"}


def _sample_float(sample: dict[str, Any]) -> float | None:
    val = sample.get("value")
    if not isinstance(val, (list, tuple)) or len(val) < 2:
        return None
    try:
        num = float(val[1])
    except (TypeError, ValueError):
        return None
    if math.isnan(num) or math.isinf(num):
        return None
    return num


class RDSMySQLCollector(BaseCollector):
    """Inspects cloud-managed RDS MySQL without requiring node_exporter."""

    def __init__(
        self,
        prom_client: PrometheusClient | None = None,
        fetcher: DirectFetcher | None = None,
        skip_direct: bool = False,
    ) -> None:
        self._prom_client = prom_client
        self._fetcher = fetcher
        self._skip_direct = skip_direct

    def _get_prom(self, context: InspectContext) -> PrometheusClient | None:
        if self._prom_client is not None:
            return self._prom_client
        prom_cfg = context.settings.get("prometheus") or {}
        pmm_cfg = context.settings.get("pmm") or {}
        if not str(prom_cfg.get("base_url") or "").strip() and not (
            str(prom_cfg.get("mode", "")).strip().lower() == "pmm"
            and str(pmm_cfg.get("base_url") or "").strip()
        ):
            return None
        return PrometheusClient.from_settings(context.settings)

    def _collect_prom(self, context: InspectContext, targets: list[Instance]) -> list[Finding]:
        prom = self._get_prom(context)
        if prom is None:
            return []
        findings: list[Finding] = []
        label_map: dict[str, list[Instance]] = {}
        for inst in targets:
            label_map.setdefault(inst.prom_mysql_instance, []).append(inst)

        checks = [
            ("rds_cpu_high", "host", "rds_cpu_usage_percent", 85.0, 95.0, "云 RDS CPU 使用率 {value:.1f}%"),
            ("rds_disk_high", "disk", "rds_disk_usage_percent", 75.0, 85.0, "云 RDS 磁盘使用率 {value:.1f}%"),
            ("rds_iops_high", "host", "rds_iops_usage_percent", 85.0, 95.0, "云 RDS IOPS 使用率 {value:.1f}%"),
        ]
        for rule_name, cat, promql, p1_thr, p0_thr, tmpl in checks:
            try:
                samples = prom.instant_query(promql)
            except Exception as exc:
                logger.warning("RDS PromQL '%s' failed: %s", rule_name, exc)
                continue
            for s in samples:
                lbl = str((s.get("metric") or {}).get("instance", "")).strip()
                val = _sample_float(s)
                if lbl not in label_map or val is None:
                    continue
                if val > p0_thr:
                    sev = "P0"
                elif val > p1_thr:
                    sev = "P1"
                else:
                    continue
                for inst in label_map[lbl]:
                    findings.append(
                        Finding(
                            instance_id=inst.id,
                            engine="rds_mysql",
                            biz=inst.biz,
                            severity=sev,
                            category=cat,
                            rule_name=rule_name,
                            summary=tmpl.format(value=val),
                            metric_val=round(val, 2),
                            source="prom",
                            details={"prom_instance": lbl},
                        )
                    )
        return findings

    def _collect_direct(self, context: InspectContext, targets: list[Instance]) -> list[Finding]:
        direct_cfg = context.settings.get("direct_check") or {}
        long_trx_p1_sec = int(direct_cfg.get("long_trx_p1_sec", 600))
        long_trx_p0_sec = int(direct_cfg.get("long_trx_p0_sec", 3600))
        always_fetch_replica = bool(direct_cfg.get("always_fetch_replica_status", True))
        findings: list[Finding] = []

        def _run_one(inst: Instance) -> list[Finding]:
            try:
                raw = (
                    self._fetcher(inst, long_trx_p1_sec, always_fetch_replica)
                    if self._fetcher is not None
                    else _fetch_real_mysql_data(inst, long_trx_p1_sec, always_fetch_replica)
                )
                # Filter out cloud provider internal system accounts from long transactions
                raw.long_trx = [
                    trx
                    for trx in raw.long_trx
                    if str(trx.get("user") or "").lower() not in _RDS_INTERNAL_USERS
                ]
                inst_findings, snap = analyze_direct_data(
                    inst, raw, long_trx_p1_sec=long_trx_p1_sec, long_trx_p0_sec=long_trx_p0_sec
                )
                context.param_snapshots[inst.id] = snap
                return inst_findings
            except Exception as exc:
                logger.warning("RDS direct check failed for %s: %s", inst.id, exc)
                return [
                    Finding(
                        instance_id=inst.id,
                        engine="rds_mysql",
                        biz=inst.biz,
                        severity="P1",
                        category="alive",
                        rule_name="direct_connect_failed",
                        summary=f"云 RDS 只读直连失败 ({inst.host}:{inst.port})：{exc}",
                        source="direct",
                    )
                ]

        with ThreadPoolExecutor(max_workers=min(8, len(targets))) as executor:
            for fut in as_completed([executor.submit(_run_one, i) for i in targets]):
                findings.extend(fut.result())
        return findings

    def collect(self, context: InspectContext) -> list[Finding]:
        targets = [i for i in context.target_instances if i.engine == "rds_mysql"]
        if not targets:
            return []
        findings = self._collect_prom(context, targets)
        if not self._skip_direct:
            findings.extend(self._collect_direct(context, targets))
        return findings
