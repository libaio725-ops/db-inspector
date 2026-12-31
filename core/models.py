"""Data models shared across collectors, evaluators, storage, and reporters."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Any

CATEGORY_LABELS: dict[str, str] = {
    "alive": "实例存活",
    "meta": "资产对账",
    "disk": "容量趋势",
    "conn": "连接健康",
    "repl": "复制健康",
    "sync": "同步链路",
    "innodb": "InnoDB",
    "slow": "慢查询趋势",
    "host": "主机资源",
    "cgroup": "资源配额/OOM",
    "role": "角色漂移",
    "param": "参数基线/漂移",
    "trx": "长事务",
}


@dataclass(frozen=True)
class SilenceRule:
    rule: str
    reason: str
    expires_at: date


@dataclass
class Instance:
    id: str
    engine: str
    version: str
    role: str
    semi_sync: bool
    env: str
    biz: str
    host: str
    port: int
    prom_mysql_instance: str
    prom_node_instance: str
    data_mount: str = "/data"
    user: str = "db_inspect"
    credential_ref: str = "env:DB_INSPECT_DEFAULT_PWD"
    connect_timeout: int = 3
    read_timeout: int = 5
    pmm_service_name: str = ""
    systemd_unit: str = ""
    silences: list[SilenceRule] = field(default_factory=list)
    extra: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class SyncLink:
    id: str
    type: str
    source_id: str
    target_id: str
    channel: str = ""
    max_lag_p1_sec: float | None = None
    max_lag_p0_sec: float | None = None
    heartbeat_table: str = ""
    extra: dict[str, Any] = field(default_factory=dict)


@dataclass
class PromRule:
    name: str
    category: str
    title: str
    target: str  # "mysql" | "node"
    promql: str
    mode: str = "threshold"  # "threshold" | "boolean_match"
    op: str = ">"
    p1: float | None = None
    p0: float | None = None
    severity: str = "P1"  # used when mode == "boolean_match"
    unit: str = ""
    summary_template: str = ""
    mount_filter: str = ""
    match_unit: bool = False
    only_roles: list[str] = field(default_factory=list)
    require_semi_sync: bool = False
    use_sync_link_thresholds: bool = False
    attach_qan_link: bool = False
    enabled: bool = True


@dataclass
class Finding:
    instance_id: str
    engine: str
    biz: str
    severity: str  # "P0" | "P1" | "INFO"
    category: str
    rule_name: str
    summary: str
    metric_val: float | None = None
    source: str = "prom"  # "prom" | "direct" | "evaluator"
    silenced: bool = False
    silence_reason: str = ""
    details: dict[str, Any] = field(default_factory=dict)


@dataclass
class ParamSnapshot:
    instance_id: str
    params: dict[str, str]
    params_hash: str
    collected_at: datetime | None = None

    @classmethod
    def from_dict(
        cls,
        instance_id: str,
        params: dict[str, Any],
        collected_at: datetime | None = None,
    ) -> ParamSnapshot:
        normalized = {str(k).lower(): "" if v is None else str(v) for k, v in params.items()}
        canonical = json.dumps(normalized, sort_keys=True, separators=(",", ":"))
        digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        return cls(
            instance_id=instance_id,
            params=normalized,
            params_hash=digest,
            collected_at=collected_at,
        )


@dataclass(frozen=True)
class ParamDiffItem:
    name: str
    old_val: str | None
    new_val: str | None


@dataclass
class ReconciliationResult:
    missing_in_prom: list[str] = field(default_factory=list)
    ghost_in_prom: list[str] = field(default_factory=list)


@dataclass
class InspectContext:
    run_id: str
    started_at: datetime
    all_instances: list[Instance]
    target_instances: list[Instance]
    sync_links: list[SyncLink]
    rules: list[PromRule]
    baseline_vars: dict[str, Any]
    settings: dict[str, Any]
    is_partial_filter: bool = False
    down_instance_ids: set[str] = field(default_factory=set)
    reconciliation: ReconciliationResult = field(default_factory=ReconciliationResult)
    param_snapshots: dict[str, ParamSnapshot] = field(default_factory=dict)
    raw_findings: list[Finding] = field(default_factory=list)

    @property
    def instances_by_id(self) -> dict[str, Instance]:
        return {inst.id: inst for inst in self.target_instances}

    @property
    def all_instances_by_id(self) -> dict[str, Instance]:
        return {inst.id: inst for inst in self.all_instances}

    @property
    def sync_links_by_target(self) -> dict[str, list[SyncLink]]:
        mapping: dict[str, list[SyncLink]] = {}
        for link in self.sync_links:
            mapping.setdefault(link.target_id, []).append(link)
        return mapping


@dataclass
class EvaluationReport:
    run_id: str
    started_at: datetime
    finished_at: datetime
    total_instances: int
    healthy_count: int
    p0_count: int
    p1_count: int
    silenced_count: int
    missing_mon_count: int
    findings: list[Finding]
    reconciliation: ReconciliationResult
    expired_silences: list[tuple[str, SilenceRule]] = field(default_factory=list)
    report_url: str = ""
    report_path: str = ""
    status: str = "SUCCESS"
    is_partial_filter: bool = False

    @property
    def p0_findings(self) -> list[Finding]:
        return [f for f in self.findings if f.severity == "P0" and not f.silenced]

    @property
    def p1_findings(self) -> list[Finding]:
        return [f for f in self.findings if f.severity == "P1" and not f.silenced]

    @property
    def silenced_findings(self) -> list[Finding]:
        return [f for f in self.findings if f.silenced]

    @property
    def info_findings(self) -> list[Finding]:
        return [f for f in self.findings if f.severity == "INFO" and not f.silenced]
