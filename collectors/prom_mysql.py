"""Channel A collector: batch Prometheus Instant Queries and asset reconciliation."""

from __future__ import annotations

import logging
import math
from typing import Any

import requests

from collectors.base import BaseCollector
from core.config_loader import resolve_secret
from core.models import Finding, InspectContext, Instance, PromRule

logger = logging.getLogger(__name__)


def _normalize_mount(path: str) -> str:
    cleaned = (path or "/").strip()
    if cleaned != "/":
        cleaned = cleaned.rstrip("/")
    return cleaned or "/"


def match_longest_mount_sample(
    data_mount: str,
    samples: list[dict[str, Any]],
) -> dict[str, Any] | None:
    """Pick filesystem sample whose mountpoint is the longest path-boundary prefix of data_mount."""
    target = _normalize_mount(data_mount)
    best_sample: dict[str, Any] | None = None
    best_len = -1

    for sample in samples:
        metric = sample.get("metric") or {}
        mp = _normalize_mount(str(metric.get("mountpoint", "")))
        if not mp:
            continue
        is_match = (
            mp == "/"
            or target == mp
            or target.startswith(mp + "/")
        )
        if is_match and len(mp) > best_len:
            best_len = len(mp)
            best_sample = sample
    return best_sample


def _extract_float(sample: dict[str, Any]) -> float | None:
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


def _compare(value: float, op: str, threshold: float) -> bool:
    if op == ">":
        return value > threshold
    if op == ">=":
        return value >= threshold
    if op == "<":
        return value < threshold
    if op == "<=":
        return value <= threshold
    if op == "==":
        return value == threshold
    if op == "!=":
        return value != threshold
    raise ValueError(f"Unsupported comparison operator: {op}")


def _pick_severity(
    value: float,
    op: str,
    p0: float | None,
    p1: float | None,
) -> str | None:
    if p0 is not None and _compare(value, op, p0):
        return "P0"
    if p1 is not None and _compare(value, op, p1):
        return "P1"
    return None


class PrometheusClient:
    """Minimal Prometheus HTTP Instant Query client (/api/v1/query)."""

    def __init__(
        self,
        base_url: str,
        timeout_sec: int = 10,
        bearer_token: str = "",
        session: requests.Session | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout_sec = timeout_sec
        self.bearer_token = bearer_token
        self.session = session or requests.Session()

    def instant_query(self, promql: str) -> list[dict[str, Any]]:
        headers: dict[str, str] = {}
        if self.bearer_token:
            headers["Authorization"] = f"Bearer {self.bearer_token}"
        url = f"{self.base_url}/api/v1/query"
        resp = self.session.get(
            url,
            params={"query": promql},
            headers=headers,
            timeout=self.timeout_sec,
        )
        resp.raise_for_status()
        payload = resp.json()
        if payload.get("status") != "success":
            err = payload.get("error", "unknown Prometheus error")
            raise RuntimeError(f"Prometheus query failed: {err}")
        data = payload.get("data") or {}
        return list(data.get("result") or [])


class PromMySQLCollector(BaseCollector):
    """Collects ~85% of MySQL & host health metrics via batch Prometheus Instant Queries."""

    def __init__(self, client: PrometheusClient | None = None) -> None:
        self._client = client

    def _get_client(self, context: InspectContext) -> PrometheusClient:
        if self._client is not None:
            return self._client
        prom_cfg = context.settings.get("prometheus") or {}
        token = resolve_secret(prom_cfg.get("bearer_token_ref"))
        return PrometheusClient(
            base_url=str(prom_cfg.get("base_url", "http://127.0.0.1:9090")),
            timeout_sec=int(prom_cfg.get("timeout_sec", 10)),
            bearer_token=token,
        )

    def _reconcile_mysql_up(
        self,
        client: PrometheusClient,
        context: InspectContext,
        mysql_targets: list[Instance],
    ) -> list[Finding]:
        findings: list[Finding] = []
        try:
            samples = client.instant_query("mysql_up")
        except Exception as exc:
            logger.error("Failed to query mysql_up: %s", exc)
            findings.append(
                Finding(
                    instance_id="prometheus",
                    engine="mysql",
                    biz="platform",
                    severity="P0",
                    category="meta",
                    rule_name="prometheus_query_failed",
                    summary=f"Prometheus 查询 `mysql_up` 失败：{exc}",
                    source="prom",
                )
            )
            return findings

        up_by_label: dict[str, float] = {}
        for sample in samples:
            inst_label = str((sample.get("metric") or {}).get("instance", "")).strip()
            val = _extract_float(sample)
            if inst_label and val is not None:
                up_by_label[inst_label] = val

        for inst in mysql_targets:
            label = inst.prom_mysql_instance
            if label not in up_by_label:
                if inst.id not in context.reconciliation.missing_in_prom:
                    context.reconciliation.missing_in_prom.append(inst.id)
                continue
            if up_by_label[label] == 0:
                context.down_instance_ids.add(inst.id)
                findings.append(
                    Finding(
                        instance_id=inst.id,
                        engine=inst.engine,
                        biz=inst.biz,
                        severity="P0",
                        category="alive",
                        rule_name="mysql_down",
                        summary=f"Prometheus `mysql_up == 0`（{label}），疑似实例宕机或 Exporter 异常",
                        metric_val=0.0,
                        source="prom",
                        details={"prom_instance": label},
                    )
                )

        if not context.is_partial_filter:
            all_known_labels = {
                inst.prom_mysql_instance
                for inst in context.all_instances
                if inst.engine == "mysql"
            }
            for label in sorted(up_by_label.keys()):
                if label not in all_known_labels:
                    context.reconciliation.ghost_in_prom.append(label)

        return findings

    def _rule_applies_to(self, rule: PromRule, inst: Instance) -> bool:
        if rule.only_roles and inst.role not in rule.only_roles:
            return False
        if rule.require_semi_sync and not inst.semi_sync:
            return False
        return True

    def _effective_thresholds(
        self,
        rule: PromRule,
        inst: Instance,
        sync_links_by_target: dict[str, list[Any]],
    ) -> tuple[float | None, float | None]:
        p0, p1 = rule.p0, rule.p1
        if rule.use_sync_link_thresholds:
            links = sync_links_by_target.get(inst.id) or []
            p0_vals = [lnk.max_lag_p0_sec for lnk in links if lnk.max_lag_p0_sec is not None]
            p1_vals = [lnk.max_lag_p1_sec for lnk in links if lnk.max_lag_p1_sec is not None]
            if p0_vals:
                p0 = min(p0_vals)
            if p1_vals:
                p1 = min(p1_vals)
        return p0, p1

    def _format_summary(
        self,
        rule: PromRule,
        value: float,
        mount: str = "",
        usage_pct: float | None = None,
        unit_name: str = "",
        device: str = "",
    ) -> str:
        # Handle PromQL predict_linear(... ) < 0 and usage > 0.5 where value is negative bytes.
        if rule.name == "disk_predict_full_7d":
            if usage_pct is not None:
                value_pct = usage_pct
            elif 0 <= value <= 1:
                value_pct = value * 100.0
            elif 1 < value <= 100:
                value_pct = value
            else:
                value_pct = 0.0
        else:
            value_pct = value * 100.0 if 0 <= value <= 1 else value

        if rule.summary_template:
            try:
                return rule.summary_template.format(
                    value=value,
                    value_pct=value_pct,
                    mount=mount or "数据盘",
                    unit=rule.unit,
                    systemd_unit=unit_name or "mysqld",
                    device=device or "disk",
                )
            except (KeyError, ValueError):
                pass
        return f"{rule.title}: {value:.2f}{rule.unit}"

    def _evaluate_rule_for_instance(
        self,
        rule: PromRule,
        inst: Instance,
        sample: dict[str, Any],
        sync_links_by_target: dict[str, list[Any]],
        disk_usage_cache: dict[tuple[str, str], float],
    ) -> Finding | None:
        value = _extract_float(sample)
        if value is None:
            return None

        metric = sample.get("metric") or {}
        mount = str(metric.get("mountpoint", ""))
        unit_name = str(metric.get("unit", ""))
        device = str(metric.get("device", ""))
        if rule.name == "disk_usage_pct" and mount:
            disk_usage_cache[(inst.id, mount)] = value

        if rule.mode == "boolean_match":
            severity = rule.severity
            p0, p1 = None, None
        else:
            p0, p1 = self._effective_thresholds(rule, inst, sync_links_by_target)
            severity = _pick_severity(value, rule.op, p0, p1)
            if severity is None:
                return None

        cached_pct = disk_usage_cache.get((inst.id, mount))
        if cached_pct is None and rule.name == "disk_predict_full_7d":
            # Fallback to any cached mount usage for this instance
            for (c_inst_id, _), pct in disk_usage_cache.items():
                if c_inst_id == inst.id:
                    cached_pct = pct
                    break

        summary = self._format_summary(
            rule, value, mount=mount, usage_pct=cached_pct, unit_name=unit_name, device=device
        )
        details: dict[str, Any] = {
            "rule_title": rule.title,
            "prom_instance": str(metric.get("instance", "")),
        }
        if mount:
            details["mountpoint"] = mount
        if unit_name:
            details["systemd_unit"] = unit_name
        if device:
            details["device"] = device
        if p0 is not None:
            details["threshold_p0"] = p0
        if p1 is not None:
            details["threshold_p1"] = p1
        if rule.attach_qan_link:
            details["attach_qan_link"] = True

        return Finding(
            instance_id=inst.id,
            engine=inst.engine,
            biz=inst.biz,
            severity=severity,
            category=rule.category,
            rule_name=rule.name,
            summary=summary,
            metric_val=value,
            source="prom",
            details=details,
        )

    def collect(self, context: InspectContext) -> list[Finding]:
        mysql_targets = [inst for inst in context.target_instances if inst.engine == "mysql"]
        if not mysql_targets:
            return []

        client = self._get_client(context)
        findings = self._reconcile_mysql_up(client, context, mysql_targets)

        mysql_label_map: dict[str, list[Instance]] = {}
        node_label_map: dict[str, list[Instance]] = {}
        for inst in mysql_targets:
            mysql_label_map.setdefault(inst.prom_mysql_instance, []).append(inst)
            node_label_map.setdefault(inst.prom_node_instance, []).append(inst)

        sync_links_by_target = context.sync_links_by_target
        disk_usage_cache: dict[tuple[str, str], float] = {}

        # Ensure disk_usage_pct runs first so disk_predict_full_7d can reuse current usage %
        ordered_rules = sorted(
            [r for r in context.rules if r.enabled],
            key=lambda r: 0 if r.name == "disk_usage_pct" else 1,
        )

        for rule in ordered_rules:
            try:
                samples = client.instant_query(rule.promql)
            except Exception as exc:
                logger.warning("Rule '%s' query failed: %s", rule.name, exc)
                findings.append(
                    Finding(
                        instance_id="prometheus",
                        engine="mysql",
                        biz="platform",
                        severity="P1",
                        category="meta",
                        rule_name="prometheus_rule_error",
                        summary=f"PromQL 规则 `{rule.name}` 执行失败：{exc}",
                        source="prom",
                        details={"rule_name": rule.name},
                    )
                )
                continue

            if not samples:
                continue

            grouped: dict[str, list[dict[str, Any]]] = {}
            for sample in samples:
                label = str((sample.get("metric") or {}).get("instance", "")).strip()
                if label:
                    grouped.setdefault(label, []).append(sample)

            target_map = node_label_map if rule.target == "node" else mysql_label_map
            for label, label_samples in grouped.items():
                insts = target_map.get(label)
                if not insts:
                    continue
                for inst in insts:
                    if not self._rule_applies_to(rule, inst):
                        continue
                    if rule.target == "mysql" and inst.id in context.down_instance_ids:
                        continue
                    candidate_samples = label_samples
                    if rule.match_unit:
                        if inst.systemd_unit:
                            candidate_samples = [
                                s
                                for s in label_samples
                                if str((s.get("metric") or {}).get("unit", "")) == inst.systemd_unit
                            ]
                        else:
                            distinct_units = {
                                str((s.get("metric") or {}).get("unit", ""))
                                for s in label_samples
                                if str((s.get("metric") or {}).get("unit", ""))
                            }
                            if len(distinct_units) > 1:
                                continue
                    if not candidate_samples:
                        continue

                    if rule.mount_filter == "data_mount":
                        matched = match_longest_mount_sample(inst.data_mount, candidate_samples)
                        if matched is not None:
                            finding = self._evaluate_rule_for_instance(
                                rule, inst, matched, sync_links_by_target, disk_usage_cache
                            )
                            if finding is not None:
                                findings.append(finding)
                    else:
                        # For non-mount rules pick the worst (highest) numeric sample if multiple
                        best_finding: Finding | None = None
                        for sample in candidate_samples:
                            candidate = self._evaluate_rule_for_instance(
                                rule, inst, sample, sync_links_by_target, disk_usage_cache
                            )
                            if candidate is None:
                                continue
                            if best_finding is None or candidate.severity < best_finding.severity:
                                best_finding = candidate
                            elif (
                                candidate.severity == best_finding.severity
                                and (candidate.metric_val or 0.0) > (best_finding.metric_val or 0.0)
                            ):
                                best_finding = candidate
                        if best_finding is not None:
                            findings.append(best_finding)

        return findings
