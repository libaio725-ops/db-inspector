"""Phase 3 cross-engine sync link collector (drainer/TiCDC, OGG, Cloud DTS)."""

from __future__ import annotations

import logging
from typing import Any

import requests

from collectors.base import BaseCollector
from collectors.prom_mysql import PrometheusClient
from core.config_loader import resolve_secret
from core.models import Finding, InspectContext, SyncLink

logger = logging.getLogger(__name__)


class SyncLinksCollector(BaseCollector):
    """Inspects heterogeneous replication links defined in sync_links.yaml."""

    def __init__(
        self,
        prom_client: PrometheusClient | None = None,
        session: requests.Session | None = None,
        timeout_sec: int = 5,
    ) -> None:
        self._prom_client = prom_client
        self._session = session or requests.Session()
        self._timeout_sec = timeout_sec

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

    def _eval_lag(
        self,
        link: SyncLink,
        biz: str,
        lag_sec: float,
        label: str,
        extra_details: dict[str, Any] | None = None,
    ) -> Finding | None:
        p0 = link.max_lag_p0_sec if link.max_lag_p0_sec is not None else 300.0
        p1 = link.max_lag_p1_sec if link.max_lag_p1_sec is not None else 30.0
        if lag_sec > p0:
            sev = "P0"
        elif lag_sec > p1:
            sev = "P1"
        else:
            return None
        details = {"link_id": link.id, "link_type": link.type, "lag_sec": lag_sec, "p1": p1, "p0": p0}
        if extra_details:
            details.update(extra_details)
        return Finding(
            instance_id=link.id,
            engine=link.type,
            biz=biz,
            severity=sev,
            category="sync",
            rule_name=f"{link.type}_lag_high",
            summary=f"{label} 延迟 {lag_sec:.0f}s（P1>{p1:.0f}s / P0>{p0:.0f}s）",
            metric_val=lag_sec,
            source="sync_api",
            details=details,
        )

    def _check_drainer(self, link: SyncLink, biz: str) -> list[Finding]:
        status_url = str(link.extra.get("status_url") or "").strip()
        if not status_url:
            return []
        try:
            resp = self._session.get(status_url, timeout=self._timeout_sec)
            resp.raise_for_status()
            data = resp.json() or {}
        except Exception as exc:
            return [
                Finding(
                    instance_id=link.id,
                    engine="drainer",
                    biz=biz,
                    severity="P0",
                    category="sync",
                    rule_name="drainer_unreachable",
                    summary=f"TiDB Drainer/TiCDC 状态接口不可达 ({status_url})：{exc}",
                    source="sync_api",
                )
            ]

        findings: list[Finding] = []
        state = str(data.get("state") or ("normal" if data.get("Synced", True) else "lagging")).lower()
        if state in ("error", "failed", "stopped", "offline"):
            err = str(data.get("error") or data.get("message") or "")
            findings.append(
                Finding(
                    instance_id=link.id,
                    engine="drainer",
                    biz=biz,
                    severity="P0",
                    category="sync",
                    rule_name="drainer_state_abnormal",
                    summary=f"TiDB Drainer/TiCDC 链路状态异常：`{state}` {err}".strip(),
                    source="sync_api",
                    details={"link_id": link.id, "state": state, "error": err},
                )
            )
        lag_raw = data.get("checkpoint_lag_sec")
        if lag_raw is None:
            lag_raw = data.get("lag_sec")
        if lag_raw is not None:
            lag_f = self._eval_lag(link, biz, float(lag_raw), "TiDB Drainer/TiCDC")
            if lag_f is not None:
                findings.append(lag_f)
        return findings

    def _check_ogg(self, link: SyncLink, biz: str) -> list[Finding]:
        rest_url = str(link.extra.get("rest_url") or "").rstrip("/")
        if not rest_url:
            return []
        findings: list[Finding] = []
        procs = []
        if link.extra.get("extract_name"):
            procs.append(("extracts", str(link.extra["extract_name"])))
        if link.extra.get("replicat_name"):
            procs.append(("replicats", str(link.extra["replicat_name"])))

        for kind, name in procs:
            url = f"{rest_url}/services/v2/{kind}/{name}"
            try:
                resp = self._session.get(url, timeout=self._timeout_sec)
                resp.raise_for_status()
                body = resp.json() or {}
                payload = body.get("response") or body
            except Exception as exc:
                findings.append(
                    Finding(
                        instance_id=link.id,
                        engine="ogg",
                        biz=biz,
                        severity="P0",
                        category="sync",
                        rule_name="ogg_api_unreachable",
                        summary=f"OGG `{kind}/{name}` REST API 不可达：{exc}",
                        source="sync_api",
                    )
                )
                continue

            status = str(payload.get("status") or "UNKNOWN").upper()
            last_err = str(payload.get("lastError") or payload.get("last_error") or "").strip()
            if status != "RUNNING":
                findings.append(
                    Finding(
                        instance_id=link.id,
                        engine="ogg",
                        biz=biz,
                        severity="P0",
                        category="sync",
                        rule_name="ogg_process_abnormal",
                        summary=f"OGG `{kind}/{name}` 状态异常：`{status}`" + (f"（{last_err}）" if last_err else ""),
                        source="sync_api",
                        details={"process": name, "kind": kind, "status": status, "last_error": last_err},
                    )
                )
            lag_raw = payload.get("lag")
            if lag_raw is None:
                lag_raw = payload.get("lag_sec")
            if lag_raw is not None:
                lag_f = self._eval_lag(
                    link, biz, float(lag_raw), f"OGG `{name}`", extra_details={"process": name}
                )
                if lag_f is not None:
                    findings.append(lag_f)
        return findings

    def _check_dts(self, link: SyncLink, biz: str) -> list[Finding]:
        api_url = str(link.extra.get("api_url") or "").strip()
        if not api_url:
            return []
        try:
            resp = self._session.get(api_url, timeout=self._timeout_sec)
            resp.raise_for_status()
            data = resp.json() or {}
        except Exception as exc:
            return [
                Finding(
                    instance_id=link.id,
                    engine="dts",
                    biz=biz,
                    severity="P0",
                    category="sync",
                    rule_name="dts_api_unreachable",
                    summary=f"云上 DTS 接口不可达 ({api_url})：{exc}",
                    source="sync_api",
                )
            ]

        findings: list[Finding] = []
        status = str(data.get("status") or "Synchronizing")
        err_msg = str(data.get("error_message") or "")
        if status.lower() in ("failed", "suspended", "abnormal", "error"):
            findings.append(
                Finding(
                    instance_id=link.id,
                    engine="dts",
                    biz=biz,
                    severity="P0",
                    category="sync",
                    rule_name="dts_task_abnormal",
                    summary=f"云上 DTS 任务状态异常：`{status}` {err_msg}".strip(),
                    source="sync_api",
                    details={"status": status, "error_message": err_msg},
                )
            )
        delay_raw = data.get("delay_sec")
        if delay_raw is not None:
            lag_f = self._eval_lag(link, biz, float(delay_raw), "云上 DTS")
            if lag_f is not None:
                findings.append(lag_f)
        return findings

    def collect(self, context: InspectContext) -> list[Finding]:
        target_ids = {inst.id for inst in context.target_instances}
        all_by_id = context.all_instances_by_id
        findings: list[Finding] = []

        for link in context.sync_links:
            if link.type == "mysql_repl":
                continue
            if context.is_partial_filter and (
                link.source_id not in target_ids and link.target_id not in target_ids
            ):
                continue
            ref_inst = all_by_id.get(link.target_id) or all_by_id.get(link.source_id)
            biz = ref_inst.biz if ref_inst else "sync"
            if link.type == "drainer":
                findings.extend(self._check_drainer(link, biz))
            elif link.type == "ogg":
                findings.extend(self._check_ogg(link, biz))
            elif link.type == "dts":
                findings.extend(self._check_dts(link, biz))
        return findings
