"""Operations metadata storage, parameter snapshot diffing, and baseline checks."""

from __future__ import annotations

import json
from abc import ABC, abstractmethod
from datetime import datetime
from typing import Any

import pymysql

from core.config_loader import resolve_secret
from core.models import EvaluationReport, Finding, Instance, ParamDiffItem, ParamSnapshot

_BOOL_TRUE = {"1", "ON", "TRUE", "YES"}
_BOOL_FALSE = {"0", "OFF", "FALSE", "NO"}


def _normalize_value_for_compare(value: str) -> str:
    upper = value.strip().upper()
    if upper in _BOOL_TRUE:
        return "ON"
    if upper in _BOOL_FALSE:
        return "OFF"
    return upper


def _normalize_params(params: dict[str, str]) -> dict[str, str]:
    normalized = {k.lower(): str(v) for k, v in params.items()}
    if "transaction_isolation" not in normalized and "tx_isolation" in normalized:
        normalized["transaction_isolation"] = normalized["tx_isolation"]
    return normalized


def diff_param_snapshots(
    prev: ParamSnapshot | None,
    curr: ParamSnapshot,
) -> list[ParamDiffItem]:
    """Compare previous and current parameter snapshots using SHA256 fast-path."""
    if prev is None or prev.params_hash == curr.params_hash:
        return []

    prev_norm = _normalize_params(prev.params)
    curr_norm = _normalize_params(curr.params)
    # Ignore alias duplicate if canonical transaction_isolation is present
    if "transaction_isolation" in prev_norm and "transaction_isolation" in curr_norm:
        prev_norm.pop("tx_isolation", None)
        curr_norm.pop("tx_isolation", None)

    diffs: list[ParamDiffItem] = []
    for key in sorted(set(prev_norm.keys()) | set(curr_norm.keys())):
        old_val = prev_norm.get(key)
        new_val = curr_norm.get(key)
        if old_val != new_val:
            diffs.append(ParamDiffItem(name=key, old_val=old_val, new_val=new_val))
    return diffs


def check_param_baseline(
    inst: Instance,
    snapshot: ParamSnapshot,
    baseline_cfg: dict[str, Any],
) -> list[Finding]:
    """Validate instance global variables against baseline_vars.yaml (engine-aware)."""
    params = _normalize_params(snapshot.params)
    rules: dict[str, dict[str, Any]] = {}
    if inst.engine in ("mysql", "rds_mysql"):
        rules.update(baseline_cfg.get("global") or {})
        by_role = baseline_cfg.get("by_role") or {}
        if inst.role in by_role and isinstance(by_role[inst.role], dict):
            rules.update(by_role[inst.role])
        if inst.engine == "rds_mysql":
            rules.pop("super_read_only", None)
    else:
        by_engine = baseline_cfg.get("by_engine") or {}
        engine_rules = by_engine.get(inst.engine) or {}
        if isinstance(engine_rules, dict):
            rules.update(engine_rules)

    findings: list[Finding] = []
    for var_name, rule in sorted(rules.items()):
        key = var_name.lower()
        if key not in params:
            continue
        actual_raw = params[key]
        reason = str(rule.get("reason", "")).strip()
        suffix = f"（{reason}）" if reason else ""

        if "expected" in rule:
            expected_raw = str(rule["expected"])
            if _normalize_value_for_compare(actual_raw) != _normalize_value_for_compare(expected_raw):
                findings.append(
                    Finding(
                        instance_id=inst.id,
                        engine=inst.engine,
                        biz=inst.biz,
                        severity="P1",
                        category="param",
                        rule_name="param_baseline_violation",
                        summary=f"参数 `{key}` 基线不符：当前 `{actual_raw}`，期望 `{expected_raw}`{suffix}",
                        source="evaluator",
                        details={"param": key, "actual": actual_raw, "expected": expected_raw, "reason": reason},
                    )
                )
        elif "in" in rule:
            allowed = [str(v) for v in rule["in"]]
            allowed_norm = {v.strip().upper() for v in allowed}
            if actual_raw.strip().upper() not in allowed_norm:
                allowed_str = "/".join(allowed)
                findings.append(
                    Finding(
                        instance_id=inst.id,
                        engine=inst.engine,
                        biz=inst.biz,
                        severity="P1",
                        category="param",
                        rule_name="param_baseline_violation",
                        summary=f"参数 `{key}` 基线不符：当前 `{actual_raw}`，期望属于 [{allowed_str}]{suffix}",
                        source="evaluator",
                        details={"param": key, "actual": actual_raw, "allowed": allowed, "reason": reason},
                    )
                )
        else:
            try:
                actual_num = float(actual_raw)
            except ValueError:
                continue
            if "min" in rule and actual_num < float(rule["min"]):
                min_val = rule["min"]
                findings.append(
                    Finding(
                        instance_id=inst.id,
                        engine=inst.engine,
                        biz=inst.biz,
                        severity="P1",
                        category="param",
                        rule_name="param_baseline_violation",
                        summary=f"参数 `{key}` 低于基线：当前 `{actual_raw}`，要求 >= `{min_val}`{suffix}",
                        metric_val=actual_num,
                        source="evaluator",
                        details={"param": key, "actual": actual_raw, "min": min_val, "reason": reason},
                    )
                )
            elif "max" in rule and actual_num > float(rule["max"]):
                max_val = rule["max"]
                findings.append(
                    Finding(
                        instance_id=inst.id,
                        engine=inst.engine,
                        biz=inst.biz,
                        severity="P1",
                        category="param",
                        rule_name="param_baseline_violation",
                        summary=f"参数 `{key}` 高于基线：当前 `{actual_raw}`，要求 <= `{max_val}`{suffix}",
                        metric_val=actual_num,
                        source="evaluator",
                        details={"param": key, "actual": actual_raw, "max": max_val, "reason": reason},
                    )
                )
    return findings


class BaseOpsStore(ABC):
    @abstractmethod
    def get_latest_param_snapshot(self, instance_id: str) -> ParamSnapshot | None:
        """Return the most recent saved parameter snapshot for an instance."""

    @abstractmethod
    def save_run(
        self,
        report: EvaluationReport,
        snapshots: dict[str, ParamSnapshot],
    ) -> None:
        """Persist run summary, findings, and parameter snapshots."""

    def get_consecutive_counts(
        self,
        keys: list[tuple[str, str]],
        max_lookback_runs: int = 30,
    ) -> dict[tuple[str, str], int]:
        """Return number of consecutive prior successful runs where each (instance_id, rule_name) appeared unsilenced."""
        return {}


class MemoryOpsStore(BaseOpsStore):
    """In-memory store used for --dry-run, --mock, and unit tests."""

    def __init__(self, initial_snapshots: dict[str, ParamSnapshot] | None = None) -> None:
        self.snapshots: dict[str, list[ParamSnapshot]] = {}
        self.saved_reports: list[EvaluationReport] = []
        if initial_snapshots:
            for inst_id, snap in initial_snapshots.items():
                self.snapshots[inst_id] = [snap]

    def get_latest_param_snapshot(self, instance_id: str) -> ParamSnapshot | None:
        history = self.snapshots.get(instance_id)
        if not history:
            return None
        return history[-1]

    def get_consecutive_counts(
        self,
        keys: list[tuple[str, str]],
        max_lookback_runs: int = 30,
    ) -> dict[tuple[str, str], int]:
        if not keys or not self.saved_reports:
            return {}
        target_set = set(keys)
        counts: dict[tuple[str, str], int] = {k: 0 for k in target_set}
        still_active = set(target_set)
        for rep in reversed(self.saved_reports[-max_lookback_runs:]):
            if rep.status != "SUCCESS":
                continue
            present = {
                (f.instance_id, f.rule_name)
                for f in rep.findings
                if not f.silenced and f.severity in ("P0", "P1")
            }
            next_active: set[tuple[str, str]] = set()
            for k in still_active:
                if k in present:
                    counts[k] += 1
                    next_active.add(k)
            still_active = next_active
            if not still_active:
                break
        return counts

    def save_run(
        self,
        report: EvaluationReport,
        snapshots: dict[str, ParamSnapshot],
    ) -> None:
        self.saved_reports.append(report)
        for inst_id, snap in snapshots.items():
            self.snapshots.setdefault(inst_id, []).append(snap)


class MySQLOpsStore(BaseOpsStore):
    """MySQL-backed operations metadata store matching sql/schema.sql."""

    def __init__(self, ops_db_cfg: dict[str, Any]) -> None:
        self._cfg = ops_db_cfg

    def _connect(self) -> pymysql.connections.Connection:
        password = resolve_secret(self._cfg.get("password_ref"))
        return pymysql.connect(
            host=self._cfg["host"],
            port=int(self._cfg.get("port", 3306)),
            user=self._cfg["user"],
            password=password,
            database=self._cfg.get("database", "db_inspector"),
            connect_timeout=int(self._cfg.get("connect_timeout", 3)),
            charset="utf8mb4",
            cursorclass=pymysql.cursors.DictCursor,
            autocommit=False,
        )

    def get_latest_param_snapshot(self, instance_id: str) -> ParamSnapshot | None:
        sql = (
            "SELECT instance_id, params_hash, params_json, collected_at "
            "FROM inspect_param_snapshots "
            "WHERE instance_id = %s "
            "ORDER BY collected_at DESC, id DESC LIMIT 1"
        )
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, (instance_id,))
                row = cur.fetchone()
        if not row:
            return None
        raw_params = row["params_json"]
        params = json.loads(raw_params) if isinstance(raw_params, (str, bytes)) else dict(raw_params)
        return ParamSnapshot(
            instance_id=row["instance_id"],
            params={str(k).lower(): str(v) for k, v in params.items()},
            params_hash=str(row["params_hash"]),
            collected_at=row.get("collected_at"),
        )

    def get_consecutive_counts(
        self,
        keys: list[tuple[str, str]],
        max_lookback_runs: int = 30,
    ) -> dict[tuple[str, str], int]:
        if not keys:
            return {}
        target_set = set(keys)
        counts: dict[tuple[str, str], int] = {k: 0 for k in target_set}
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT run_id FROM inspect_runs "
                    "WHERE status = 'SUCCESS' "
                    "ORDER BY started_at DESC, run_id DESC LIMIT %s",
                    (int(max_lookback_runs),),
                )
                run_ids = [row["run_id"] for row in cur.fetchall() or []]
                if not run_ids:
                    return counts
                placeholders = ",".join(["%s"] * len(run_ids))
                cur.execute(
                    f"SELECT run_id, instance_id, rule_name FROM inspect_findings "
                    f"WHERE run_id IN ({placeholders}) AND silenced = 0 AND severity IN ('P0', 'P1')",
                    tuple(run_ids),
                )
                by_run: dict[str, set[tuple[str, str]]] = {rid: set() for rid in run_ids}
                for row in cur.fetchall() or []:
                    pair = (str(row["instance_id"]), str(row["rule_name"]))
                    if pair in target_set:
                        by_run[row["run_id"]].add(pair)

        still_active = set(target_set)
        for rid in run_ids:
            present = by_run.get(rid) or set()
            next_active: set[tuple[str, str]] = set()
            for k in still_active:
                if k in present:
                    counts[k] += 1
                    next_active.add(k)
            still_active = next_active
            if not still_active:
                break
        return counts

    def save_run(
        self,
        report: EvaluationReport,
        snapshots: dict[str, ParamSnapshot],
    ) -> None:
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO inspect_runs (
                        run_id, started_at, finished_at, total_instances,
                        healthy_count, p0_count, p1_count, missing_mon_count,
                        report_url, status
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON DUPLICATE KEY UPDATE
                        finished_at = VALUES(finished_at),
                        total_instances = VALUES(total_instances),
                        healthy_count = VALUES(healthy_count),
                        p0_count = VALUES(p0_count),
                        p1_count = VALUES(p1_count),
                        missing_mon_count = VALUES(missing_mon_count),
                        report_url = VALUES(report_url),
                        status = VALUES(status)
                    """,
                    (
                        report.run_id,
                        report.started_at,
                        report.finished_at,
                        report.total_instances,
                        report.healthy_count,
                        report.p0_count,
                        report.p1_count,
                        report.missing_mon_count,
                        (report.report_url or "")[:512] or None,
                        report.status,
                    ),
                )

                if report.findings:
                    finding_rows = [
                        (
                            report.run_id,
                            f.instance_id[:128],
                            f.engine[:32],
                            f.biz[:64],
                            f.severity[:8],
                            f.category[:32],
                            f.rule_name[:64],
                            f.summary[:512],
                            f.metric_val,
                            1 if f.silenced else 0,
                        )
                        for f in report.findings
                    ]
                    cur.executemany(
                        """
                        INSERT INTO inspect_findings (
                            run_id, instance_id, engine, biz, severity,
                            category, rule_name, summary, metric_val, silenced
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        """,
                        finding_rows,
                    )

                if snapshots:
                    snap_rows = [
                        (
                            report.run_id,
                            snap.instance_id[:128],
                            snap.params_hash,
                            json.dumps(snap.params, sort_keys=True, separators=(",", ":")),
                            snap.collected_at or datetime.now(),
                        )
                        for snap in snapshots.values()
                    ]
                    cur.executemany(
                        """
                        INSERT INTO inspect_param_snapshots (
                            run_id, instance_id, params_hash, params_json, collected_at
                        ) VALUES (%s, %s, %s, %s, %s)
                        ON DUPLICATE KEY UPDATE
                            params_hash = VALUES(params_hash),
                            params_json = VALUES(params_json),
                            collected_at = VALUES(collected_at)
                        """,
                        snap_rows,
                    )
            conn.commit()
