"""Phase 3 TiDB dual-channel collector (Prometheus + MySQL-protocol port 4000)."""

from __future__ import annotations

import logging
import math
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Callable

import pymysql

from collectors.base import BaseCollector
from collectors.prom_mysql import PrometheusClient
from core.config_loader import resolve_secret
from core.models import Finding, InspectContext, Instance, ParamSnapshot

logger = logging.getLogger(__name__)

TIDB_CRITICAL_VARS: tuple[str, ...] = (
    "tidb_mem_quota_query",
    "tidb_gc_life_time",
    "tidb_enable_async_commit",
    "tidb_enable_1pc",
    "autocommit",
    "tx_isolation",
    "transaction_isolation",
)

_TIDB_VARS_SQL = (
    "SHOW GLOBAL VARIABLES WHERE Variable_name IN ("
    + ",".join(f"'{v}'" for v in TIDB_CRITICAL_VARS)
    + ")"
)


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


@dataclass
class TiDBDirectData:
    version: str
    variables: dict[str, str] = field(default_factory=dict)
    long_trx: list[dict[str, Any]] = field(default_factory=list)


def _fetch_real_tidb_data(inst: Instance, long_trx_p1_sec: int) -> TiDBDirectData:
    password = resolve_secret(inst.credential_ref)
    conn = pymysql.connect(
        host=inst.host,
        port=inst.port,
        user=inst.user,
        password=password,
        connect_timeout=inst.connect_timeout,
        read_timeout=inst.read_timeout,
        charset="utf8mb4",
        cursorclass=pymysql.cursors.DictCursor,
        autocommit=True,
    )
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT VERSION() AS version")
            ver = str((cur.fetchone() or {}).get("version", ""))

            cur.execute(_TIDB_VARS_SQL)
            variables: dict[str, str] = {}
            for row in cur.fetchall() or []:
                name = str(row.get("Variable_name") or row.get("VARIABLE_NAME") or "").lower()
                val = row.get("Value") if "Value" in row else row.get("VALUE")
                if name:
                    variables[name] = "" if val is None else str(val)

            long_trx: list[dict[str, Any]] = []
            try:
                cur.execute(
                    """
                    SELECT
                        t.ID AS trx_id,
                        TIMESTAMPDIFF(SECOND, t.CURRENT_START_TIME, NOW()) AS duration_sec,
                        0 AS trx_rows_locked,
                        0 AS trx_rows_modified,
                        p.USER AS user,
                        p.HOST AS host,
                        p.DB AS db,
                        LEFT(COALESCE(p.INFO, t.RELATED_DIGEST, ''), 200) AS query_snippet
                    FROM INFORMATION_SCHEMA.TIDB_TRX t
                    LEFT JOIN INFORMATION_SCHEMA.PROCESSLIST p
                        ON t.SESSION_ID = p.ID
                    WHERE t.CURRENT_START_TIME IS NOT NULL
                      AND TIMESTAMPDIFF(SECOND, t.CURRENT_START_TIME, NOW()) >= %s
                    ORDER BY duration_sec DESC
                    LIMIT 10
                    """,
                    (int(long_trx_p1_sec),),
                )
                long_trx = list(cur.fetchall() or [])
            except Exception:
                cur.execute(
                    """
                    SELECT
                        ID AS trx_id,
                        TIME AS duration_sec,
                        0 AS trx_rows_locked,
                        0 AS trx_rows_modified,
                        USER AS user,
                        HOST AS host,
                        DB AS db,
                        LEFT(COALESCE(INFO, ''), 200) AS query_snippet
                    FROM INFORMATION_SCHEMA.PROCESSLIST
                    WHERE COMMAND != 'Sleep' AND TIME >= %s
                    ORDER BY TIME DESC
                    LIMIT 10
                    """,
                    (int(long_trx_p1_sec),),
                )
                long_trx = list(cur.fetchall() or [])

            return TiDBDirectData(version=ver, variables=variables, long_trx=long_trx)
    finally:
        conn.close()


TiDBFetcher = Callable[[Instance, int], TiDBDirectData]


class TiDBCollector(BaseCollector):
    """Collects TiDB health metrics via Prometheus and direct MySQL-protocol checks."""

    def __init__(
        self,
        prom_client: PrometheusClient | None = None,
        fetcher: TiDBFetcher | None = None,
        skip_direct: bool = False,
    ) -> None:
        self._prom_client = prom_client
        self._fetcher = fetcher or _fetch_real_tidb_data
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

    @staticmethod
    def _prom_label(inst: Instance) -> str:
        return str(inst.extra.get("prom_tidb_instance") or inst.prom_mysql_instance)

    def _collect_prom(self, context: InspectContext, targets: list[Instance]) -> list[Finding]:
        prom = self._get_prom(context)
        if prom is None:
            return []
        findings: list[Finding] = []
        label_map: dict[str, list[Instance]] = {}
        for inst in targets:
            label_map.setdefault(self._prom_label(inst), []).append(inst)

        # 1. Alive & reconciliation via tidb_server_connections / up
        seen: dict[str, float] = {}
        try:
            for s in prom.instant_query("up"):
                lbl = str((s.get("metric") or {}).get("instance", "")).strip()
                val = _sample_float(s)
                if lbl and val is not None:
                    seen[lbl] = val
        except Exception as exc:
            logger.warning("TiDB Prometheus 'up' query failed: %s", exc)
            return findings

        for inst in targets:
            lbl = self._prom_label(inst)
            if lbl not in seen:
                if inst.id not in context.reconciliation.missing_in_prom:
                    context.reconciliation.missing_in_prom.append(inst.id)
                continue
            if seen[lbl] == 0:
                context.down_instance_ids.add(inst.id)
                findings.append(
                    Finding(
                        instance_id=inst.id,
                        engine="tidb",
                        biz=inst.biz,
                        severity="P0",
                        category="alive",
                        rule_name="tidb_down",
                        summary=f"TiDB 目标 `{lbl}` Prometheus `up == 0`",
                        metric_val=0.0,
                        source="prom",
                    )
                )

        # 2. Metric threshold checks
        checks = [
            (
                "tidb_query_p99_high",
                "slow",
                "histogram_quantile(0.99, sum by (le, instance) (rate(tidb_server_handle_query_duration_seconds_bucket[5m])))",
                0.5,
                2.0,
                "TiDB P99 SQL 延迟 {value:.2f}s",
            ),
            (
                "tidb_connections_high",
                "conn",
                "tidb_server_connections",
                1500.0,
                2500.0,
                "TiDB 当前连接数 {value:.0f}",
            ),
            (
                "tidb_expensive_queries_12h",
                "slow",
                "increase(tidb_executor_expensive_query_total[12h])",
                50.0,
                None,
                "TiDB 近 12h Expensive Query 新增 {value:.0f} 次",
            ),
        ]
        for rule_name, cat, promql, p1_thr, p0_thr, tmpl in checks:
            try:
                samples = prom.instant_query(promql)
            except Exception as exc:
                logger.warning("TiDB PromQL '%s' failed: %s", rule_name, exc)
                continue
            for s in samples:
                lbl = str((s.get("metric") or {}).get("instance", "")).strip()
                val = _sample_float(s)
                if lbl not in label_map or val is None:
                    continue
                if p0_thr is not None and val > p0_thr:
                    sev = "P0"
                elif val > p1_thr:
                    sev = "P1"
                else:
                    continue
                for inst in label_map[lbl]:
                    if inst.id in context.down_instance_ids:
                        continue
                    findings.append(
                        Finding(
                            instance_id=inst.id,
                            engine="tidb",
                            biz=inst.biz,
                            severity=sev,
                            category=cat,
                            rule_name=rule_name,
                            summary=tmpl.format(value=val),
                            metric_val=round(val, 4),
                            source="prom",
                            details={"prom_instance": lbl},
                        )
                    )
        return findings

    def _collect_direct(self, context: InspectContext, targets: list[Instance]) -> list[Finding]:
        direct_cfg = context.settings.get("direct_check") or {}
        long_trx_p1_sec = int(direct_cfg.get("long_trx_p1_sec", 600))
        long_trx_p0_sec = int(direct_cfg.get("long_trx_p0_sec", 3600))
        active = [inst for inst in targets if inst.id not in context.down_instance_ids]
        if not active:
            return []

        findings: list[Finding] = []

        def _run_one(inst: Instance) -> list[Finding]:
            inst_findings: list[Finding] = []
            try:
                raw = self._fetcher(inst, long_trx_p1_sec)
                context.param_snapshots[inst.id] = ParamSnapshot.from_dict(
                    inst.id, raw.variables, collected_at=datetime.now()
                )
                if raw.long_trx:
                    top = max(raw.long_trx, key=lambda r: int(r.get("duration_sec") or 0))
                    max_dur = int(top.get("duration_sec") or 0)
                    sev = "P0" if max_dur >= long_trx_p0_sec else "P1"
                    inst_findings.append(
                        Finding(
                            instance_id=inst.id,
                            engine="tidb",
                            biz=inst.biz,
                            severity=sev,
                            category="trx",
                            rule_name="tidb_long_running_trx",
                            summary=(
                                f"TiDB 存在 {len(raw.long_trx)} 个长事务，最长持续 {max_dur:,}s "
                                f"(来源={top.get('user') or '?'}@{top.get('host') or '?'})"
                            ),
                            metric_val=float(max_dur),
                            source="direct",
                            details={"transactions": raw.long_trx, "version": raw.version},
                        )
                    )
            except Exception as exc:
                logger.warning("TiDB direct check failed for %s: %s", inst.id, exc)
                inst_findings.append(
                    Finding(
                        instance_id=inst.id,
                        engine="tidb",
                        biz=inst.biz,
                        severity="P1",
                        category="alive",
                        rule_name="direct_connect_failed",
                        summary=f"TiDB 只读直连失败 ({inst.host}:{inst.port})：{exc}",
                        source="direct",
                    )
                )
            return inst_findings

        with ThreadPoolExecutor(max_workers=min(8, len(active))) as executor:
            for fut in as_completed([executor.submit(_run_one, i) for i in active]):
                findings.extend(fut.result())
        return findings

    def collect(self, context: InspectContext) -> list[Finding]:
        targets = [i for i in context.target_instances if i.engine == "tidb"]
        if not targets:
            return []
        findings = self._collect_prom(context, targets)
        if not self._skip_direct:
            findings.extend(self._collect_direct(context, targets))
        return findings
