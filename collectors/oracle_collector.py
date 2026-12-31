"""Phase 3 Oracle dual-channel collector (oracledb_exporter + python-oracledb Thin mode)."""

from __future__ import annotations

import logging
import math
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Callable

from collectors.base import BaseCollector
from collectors.prom_mysql import PrometheusClient
from core.config_loader import resolve_secret
from core.models import Finding, InspectContext, Instance, ParamSnapshot

logger = logging.getLogger(__name__)

ORACLE_CRITICAL_PARAMS: tuple[str, ...] = (
    "processes",
    "sessions",
    "open_cursors",
    "undo_retention",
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
class OracleDirectData:
    instance_status: str
    version: str
    parameters: dict[str, str] = field(default_factory=dict)
    long_trx: list[dict[str, Any]] = field(default_factory=list)
    tablespaces: list[dict[str, Any]] = field(default_factory=list)


def _fetch_real_oracle_data(inst: Instance, long_trx_p1_sec: int) -> OracleDirectData:
    import oracledb  # Thin mode (no Oracle Instant Client needed)

    password = resolve_secret(inst.credential_ref)
    service_name = str(inst.extra.get("service_name") or "FREEPDB1")
    with oracledb.connect(
        user=inst.user,
        password=password,
        host=inst.host,
        port=inst.port,
        service_name=service_name,
        tcp_connect_timeout=float(inst.connect_timeout),
    ) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT STATUS, VERSION FROM V$INSTANCE")
            inst_row = cur.fetchone() or ("UNKNOWN", "")
            status_val, version_val = str(inst_row[0] or "UNKNOWN"), str(inst_row[1] or "")

            placeholders = ",".join(f"'{p}'" for p in ORACLE_CRITICAL_PARAMS)
            cur.execute(f"SELECT NAME, VALUE FROM V$PARAMETER WHERE NAME IN ({placeholders})")
            params = {str(r[0]).lower(): "" if r[1] is None else str(r[1]) for r in cur.fetchall() or []}

            cur.execute(
                """
                SELECT
                    t.XIDUSN || '.' || t.XIDSLOT || '.' || t.XIDSQN AS trx_id,
                    ROUND((SYSDATE - t.START_DATE) * 86400) AS duration_sec,
                    s.USERNAME AS username,
                    s.MACHINE AS host,
                    NVL(s.MODULE, '') AS module
                FROM V$TRANSACTION t
                JOIN V$SESSION s ON t.SES_ADDR = s.SADDR
                WHERE (SYSDATE - t.START_DATE) * 86400 >= :min_sec
                ORDER BY duration_sec DESC
                FETCH FIRST 10 ROWS ONLY
                """,
                {"min_sec": int(long_trx_p1_sec)},
            )
            long_trx = [
                {
                    "trx_id": str(r[0]),
                    "duration_sec": int(r[1] or 0),
                    "trx_rows_locked": 0,
                    "trx_rows_modified": 0,
                    "user": str(r[2] or "?"),
                    "host": str(r[3] or "?"),
                    "db": service_name,
                    "query_snippet": str(r[4] or "active V$TRANSACTION"),
                }
                for r in cur.fetchall() or []
            ]

            tablespaces: list[dict[str, Any]] = []
            try:
                cur.execute(
                    "SELECT TABLESPACE_NAME, ROUND(USED_PERCENT, 2) "
                    "FROM DBA_TABLESPACE_USAGE_METRICS"
                )
                tablespaces = [
                    {"tablespace": str(r[0]), "used_pct": float(r[1] or 0.0)}
                    for r in cur.fetchall() or []
                ]
            except Exception:
                tablespaces = []

            return OracleDirectData(
                instance_status=status_val,
                version=version_val,
                parameters=params,
                long_trx=long_trx,
                tablespaces=tablespaces,
            )


OracleFetcher = Callable[[Instance, int], OracleDirectData]


class OracleCollector(BaseCollector):
    """Collects Oracle health via oracledb_exporter (Prometheus) and python-oracledb Thin mode."""

    def __init__(
        self,
        prom_client: PrometheusClient | None = None,
        fetcher: OracleFetcher | None = None,
        skip_direct: bool = False,
    ) -> None:
        self._prom_client = prom_client
        self._fetcher = fetcher or _fetch_real_oracle_data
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
        return str(inst.extra.get("prom_oracle_instance") or inst.prom_mysql_instance)

    def _collect_prom(
        self,
        context: InspectContext,
        targets: list[Instance],
    ) -> tuple[list[Finding], set[str]]:
        prom = self._get_prom(context)
        if prom is None:
            return [], set()

        findings: list[Finding] = []
        tbs_seen_ids: set[str] = set()
        label_map: dict[str, list[Instance]] = {}
        for inst in targets:
            label_map.setdefault(self._prom_label(inst), []).append(inst)

        seen_up: dict[str, float] = {}
        try:
            for s in prom.instant_query("oracledb_up"):
                lbl = str((s.get("metric") or {}).get("instance", "")).strip()
                val = _sample_float(s)
                if lbl and val is not None:
                    seen_up[lbl] = val
        except Exception as exc:
            logger.warning("Oracle Prometheus 'oracledb_up' query failed: %s", exc)
            return findings, tbs_seen_ids

        for inst in targets:
            lbl = self._prom_label(inst)
            if lbl not in seen_up:
                if inst.id not in context.reconciliation.missing_in_prom:
                    context.reconciliation.missing_in_prom.append(inst.id)
                continue
            if seen_up[lbl] == 0:
                context.down_instance_ids.add(inst.id)
                findings.append(
                    Finding(
                        instance_id=inst.id,
                        engine="oracle",
                        biz=inst.biz,
                        severity="P0",
                        category="alive",
                        rule_name="oracle_down",
                        summary=f"Oracle Exporter `{lbl}` `oracledb_up == 0`",
                        metric_val=0.0,
                        source="prom",
                    )
                )

        # Tablespace usage %
        try:
            tbs_samples = prom.instant_query("oracledb_tablespace_used_percent")
            for s in tbs_samples:
                metric = s.get("metric") or {}
                lbl = str(metric.get("instance", "")).strip()
                tbs = str(metric.get("tablespace", "")).upper()
                val = _sample_float(s)
                if lbl not in label_map or val is None:
                    continue
                for inst in label_map[lbl]:
                    tbs_seen_ids.add(inst.id)
                    if inst.id in context.down_instance_ids:
                        continue
                    if tbs.startswith(("TEMP", "UNDOTBS")) and not inst.extra.get("check_temp_undo", False):
                        continue
                    if val > 85:
                        sev = "P0"
                    elif val > 75:
                        sev = "P1"
                    else:
                        continue
                    findings.append(
                        Finding(
                            instance_id=inst.id,
                            engine="oracle",
                            biz=inst.biz,
                            severity=sev,
                            category="disk",
                            rule_name="oracle_tablespace_high",
                            summary=f"Oracle 表空间 `{tbs}` 使用率 {val:.1f}%",
                            metric_val=round(val, 2),
                            source="prom",
                            details={"tablespace": tbs, "prom_instance": lbl},
                        )
                    )
        except Exception as exc:
            logger.warning("Oracle tablespace PromQL failed: %s", exc)

        # Sessions / processes resource utilization
        try:
            res_q = (
                '100 * oracledb_resource_current_utilization{resource_name=~"sessions|processes"} '
                '/ clamp_min(oracledb_resource_limit_value{resource_name=~"sessions|processes"}, 1)'
            )
            for s in prom.instant_query(res_q):
                metric = s.get("metric") or {}
                lbl = str(metric.get("instance", "")).strip()
                res_name = str(metric.get("resource_name", "resource"))
                val = _sample_float(s)
                if lbl not in label_map or val is None:
                    continue
                if val > 85:
                    sev = "P0"
                elif val > 75:
                    sev = "P1"
                else:
                    continue
                for inst in label_map[lbl]:
                    if inst.id in context.down_instance_ids:
                        continue
                    findings.append(
                        Finding(
                            instance_id=inst.id,
                            engine="oracle",
                            biz=inst.biz,
                            severity=sev,
                            category="conn",
                            rule_name="oracle_resource_high",
                            summary=f"Oracle `{res_name}` 使用率 {val:.1f}%",
                            metric_val=round(val, 2),
                            source="prom",
                            details={"resource_name": res_name, "prom_instance": lbl},
                        )
                    )
        except Exception as exc:
            logger.warning("Oracle resource PromQL failed: %s", exc)

        return findings, tbs_seen_ids

    def _collect_direct(
        self,
        context: InspectContext,
        targets: list[Instance],
        tbs_seen_ids: set[str],
    ) -> list[Finding]:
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
                if raw.instance_status.upper() != "OPEN":
                    inst_findings.append(
                        Finding(
                            instance_id=inst.id,
                            engine="oracle",
                            biz=inst.biz,
                            severity="P0",
                            category="alive",
                            rule_name="oracle_instance_not_open",
                            summary=f"Oracle 实例状态异常：STATUS=`{raw.instance_status}`（期望 `OPEN`）",
                            source="direct",
                            details={"version": raw.version, "status": raw.instance_status},
                        )
                    )
                context.param_snapshots[inst.id] = ParamSnapshot.from_dict(
                    inst.id, raw.parameters, collected_at=datetime.now()
                )
                if raw.long_trx:
                    top = max(raw.long_trx, key=lambda r: int(r.get("duration_sec") or 0))
                    max_dur = int(top.get("duration_sec") or 0)
                    sev = "P0" if max_dur >= long_trx_p0_sec else "P1"
                    inst_findings.append(
                        Finding(
                            instance_id=inst.id,
                            engine="oracle",
                            biz=inst.biz,
                            severity=sev,
                            category="trx",
                            rule_name="oracle_long_running_trx",
                            summary=(
                                f"Oracle 存在 {len(raw.long_trx)} 个长事务，最长持续 {max_dur:,}s "
                                f"(来源={top.get('user')}@{top.get('host')})"
                            ),
                            metric_val=float(max_dur),
                            source="direct",
                            details={"transactions": raw.long_trx, "version": raw.version},
                        )
                    )
                # Fallback tablespace check if Prometheus did not report tablespaces
                if inst.id not in tbs_seen_ids:
                    for tb in raw.tablespaces:
                        name = str(tb.get("tablespace", "")).upper()
                        pct = float(tb.get("used_pct") or 0.0)
                        if name.startswith(("TEMP", "UNDOTBS")) and not inst.extra.get("check_temp_undo", False):
                            continue
                        if pct > 85:
                            sev = "P0"
                        elif pct > 75:
                            sev = "P1"
                        else:
                            continue
                        inst_findings.append(
                            Finding(
                                instance_id=inst.id,
                                engine="oracle",
                                biz=inst.biz,
                                severity=sev,
                                category="disk",
                                rule_name="oracle_tablespace_high",
                                summary=f"Oracle 表空间 `{name}` 使用率 {pct:.1f}%",
                                metric_val=round(pct, 2),
                                source="direct",
                                details={"tablespace": name},
                            )
                        )
            except Exception as exc:
                logger.warning("Oracle direct check failed for %s: %s", inst.id, exc)
                inst_findings.append(
                    Finding(
                        instance_id=inst.id,
                        engine="oracle",
                        biz=inst.biz,
                        severity="P1",
                        category="alive",
                        rule_name="direct_connect_failed",
                        summary=f"Oracle 只读直连失败 ({inst.host}:{inst.port})：{exc}",
                        source="direct",
                    )
                )
            return inst_findings

        with ThreadPoolExecutor(max_workers=min(4, len(active))) as executor:
            for fut in as_completed([executor.submit(_run_one, i) for i in active]):
                findings.extend(fut.result())
        return findings

    def collect(self, context: InspectContext) -> list[Finding]:
        targets = [i for i in context.target_instances if i.engine == "oracle"]
        if not targets:
            return []
        findings, tbs_seen_ids = self._collect_prom(context, targets)
        if not self._skip_direct:
            findings.extend(self._collect_direct(context, targets, tbs_seen_ids))
        return findings
