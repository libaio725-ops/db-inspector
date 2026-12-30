"""Channel B collector: least-privilege, MySQL 5.7-safe concurrent direct checks."""

from __future__ import annotations

import logging
import re
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Callable

import pymysql

from collectors.base import BaseCollector
from core.config_loader import resolve_secret
from core.models import Finding, InspectContext, Instance, ParamSnapshot, SyncLink

_HEARTBEAT_TABLE_RE = re.compile(r"^[A-Za-z0-9_]+\.[A-Za-z0-9_]+$")

logger = logging.getLogger(__name__)

CRITICAL_VARIABLES: tuple[str, ...] = (
    "read_only",
    "super_read_only",
    "sync_binlog",
    "innodb_flush_log_at_trx_commit",
    "binlog_format",
    "gtid_mode",
    "enforce_gtid_consistency",
    "max_connections",
    "long_query_time",
    "innodb_lock_wait_timeout",
    "transaction_isolation",
    "tx_isolation",
)

_VARS_PLACEHOLDERS = ",".join(f"'{v}'" for v in CRITICAL_VARIABLES)
_SQL_VARIABLES = f"SHOW GLOBAL VARIABLES WHERE Variable_name IN ({_VARS_PLACEHOLDERS})"
_SQL_LONG_TRX = """
SELECT
    t.trx_id,
    TIMESTAMPDIFF(SECOND, t.trx_started, NOW()) AS duration_sec,
    t.trx_rows_locked,
    t.trx_rows_modified,
    p.USER AS user,
    p.HOST AS host,
    p.DB AS db,
    LEFT(COALESCE(p.INFO, t.trx_query, ''), 200) AS query_snippet
FROM information_schema.INNODB_TRX t
LEFT JOIN information_schema.PROCESSLIST p
    ON t.trx_mysql_thread_id = p.ID
WHERE TIMESTAMPDIFF(SECOND, t.trx_started, NOW()) >= %s
ORDER BY duration_sec DESC
LIMIT 10
"""


def parse_mysql_version(version_str: str) -> tuple[int, int, int]:
    """Parse MySQL version string (e.g. '5.7.44-log', '8.0.22-azure', '8.4.3') into a 3-tuple."""
    match = re.match(r"^\s*(\d+)\.(\d+)(?:\.(\d+))?", str(version_str or ""))
    if not match:
        return (5, 7, 0)
    major = int(match.group(1))
    minor = int(match.group(2))
    patch = int(match.group(3) or 0)
    return (major, minor, patch)


def replication_status_sql(version_str: str) -> str:
    """Route replication status SQL for MySQL 5.7/8.0.21- vs 8.0.22+/8.4."""
    return "SHOW REPLICA STATUS" if parse_mysql_version(version_str) >= (8, 0, 22) else "SHOW SLAVE STATUS"


def _to_bool_int(val: Any) -> int:
    if isinstance(val, bool):
        return 1 if val else 0
    if isinstance(val, (int, float)):
        return 1 if val != 0 else 0
    s = str(val or "").strip().upper()
    return 1 if s in ("1", "ON", "TRUE", "YES") else 0


@dataclass
class DirectCheckRawData:
    version: str
    read_only: int
    super_read_only: int
    variables: dict[str, str] = field(default_factory=dict)
    long_trx: list[dict[str, Any]] = field(default_factory=list)
    replica_statuses: list[dict[str, Any]] = field(default_factory=list)
    heartbeat_lags: list[dict[str, Any]] = field(default_factory=list)


def validate_heartbeat_table(name: str) -> bool:
    return bool(_HEARTBEAT_TABLE_RE.match((name or "").strip()))


def _fetch_real_mysql_data(
    inst: Instance,
    long_trx_p1_sec: int,
    always_fetch_replica: bool,
    heartbeat_links: list[SyncLink] | None = None,
) -> DirectCheckRawData:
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
            try:
                cur.execute(
                    "SELECT VERSION() AS version, @@read_only AS read_only, @@super_read_only AS super_read_only"
                )
                meta = cur.fetchone() or {}
            except pymysql.err.OperationalError:
                cur.execute("SELECT VERSION() AS version, @@read_only AS read_only")
                meta = cur.fetchone() or {}
                meta["super_read_only"] = 0

            version = str(meta.get("version", ""))
            read_only = _to_bool_int(meta.get("read_only", 0))
            super_read_only = _to_bool_int(meta.get("super_read_only", 0))

            cur.execute(_SQL_VARIABLES)
            variables: dict[str, str] = {}
            for row in cur.fetchall() or []:
                name = str(row.get("Variable_name") or row.get("VARIABLE_NAME") or "").lower()
                val = row.get("Value") if "Value" in row else row.get("VALUE")
                if name:
                    variables[name] = "" if val is None else str(val)

            cur.execute(_SQL_LONG_TRX, (int(long_trx_p1_sec),))
            long_trx = list(cur.fetchall() or [])

            replica_statuses: list[dict[str, Any]] = []
            if inst.role == "replica" or always_fetch_replica:
                sql = replication_status_sql(version)
                cur.execute(sql)
                replica_statuses = list(cur.fetchall() or [])

            heartbeat_lags: list[dict[str, Any]] = []
            for lnk in heartbeat_links or []:
                hb_table = (lnk.heartbeat_table or "").strip()
                if not hb_table:
                    continue
                if not validate_heartbeat_table(hb_table):
                    heartbeat_lags.append(
                        {"link_id": lnk.id, "table": hb_table, "error": "invalid table identifier"}
                    )
                    continue
                try:
                    schema_part, table_part = hb_table.split(".", 1)
                    cur.execute(
                        f"SELECT TIMESTAMPDIFF(SECOND, MAX(ts), NOW()) AS hb_lag_sec "
                        f"FROM `{schema_part}`.`{table_part}`"
                    )
                    hb_row = cur.fetchone() or {}
                    heartbeat_lags.append(
                        {
                            "link_id": lnk.id,
                            "table": hb_table,
                            "lag_sec": hb_row.get("hb_lag_sec"),
                            "p1": lnk.max_lag_p1_sec,
                            "p0": lnk.max_lag_p0_sec,
                        }
                    )
                except Exception as exc:
                    heartbeat_lags.append(
                        {"link_id": lnk.id, "table": hb_table, "error": str(exc)}
                    )

            return DirectCheckRawData(
                version=version,
                read_only=read_only,
                super_read_only=super_read_only,
                variables=variables,
                long_trx=long_trx,
                replica_statuses=replica_statuses,
                heartbeat_lags=heartbeat_lags,
            )
    finally:
        conn.close()


def _get_ci(row: dict[str, Any], *keys: str) -> Any:
    lower_map = {str(k).lower(): v for k, v in row.items()}
    for key in keys:
        if key.lower() in lower_map:
            return lower_map[key.lower()]
    return None


def analyze_direct_data(
    inst: Instance,
    data: DirectCheckRawData,
    long_trx_p1_sec: int = 600,
    long_trx_p0_sec: int = 3600,
) -> tuple[list[Finding], ParamSnapshot]:
    findings: list[Finding] = []
    snapshot = ParamSnapshot.from_dict(inst.id, data.variables, collected_at=datetime.now())

    # 1. Role & topology drift check
    if inst.role == "primary" and data.read_only == 1:
        findings.append(
            Finding(
                instance_id=inst.id,
                engine=inst.engine,
                biz=inst.biz,
                severity="P0",
                category="role",
                rule_name="role_drift",
                summary=f"清单为 `primary`，但 `read_only=1`（super_read_only={data.super_read_only}），疑似发生过切换未更新清单",
                source="direct",
                details={"expected_role": "primary", "read_only": data.read_only, "version": data.version},
            )
        )
    elif inst.role == "replica" and data.read_only == 0:
        if not data.replica_statuses:
            findings.append(
                Finding(
                    instance_id=inst.id,
                    engine=inst.engine,
                    biz=inst.biz,
                    severity="P0",
                    category="role",
                    rule_name="role_drift",
                    summary="清单为 `replica`，但 `read_only=0` 且无主从进程，疑似发生过切换未更新清单",
                    source="direct",
                    details={"expected_role": "replica", "read_only": 0, "has_repl": False, "version": data.version},
                )
            )
        else:
            findings.append(
                Finding(
                    instance_id=inst.id,
                    engine=inst.engine,
                    biz=inst.biz,
                    severity="P1",
                    category="role",
                    rule_name="role_drift",
                    summary="清单为 `replica`，但 `read_only=0`（存在误写风险，请确认是否已豁免）",
                    source="direct",
                    details={"expected_role": "replica", "read_only": 0, "has_repl": True, "version": data.version},
                )
            )

    # 3. Long running transactions
    qualifying_trx = [
        trx for trx in data.long_trx if int(trx.get("duration_sec") or 0) >= long_trx_p1_sec
    ]
    if qualifying_trx:
        top = max(qualifying_trx, key=lambda r: int(r.get("duration_sec") or 0))
        max_dur = int(top.get("duration_sec") or 0)
        severity = "P0" if max_dur >= long_trx_p0_sec else "P1"
        rows_locked = int(top.get("trx_rows_locked") or 0)
        rows_mod = int(top.get("trx_rows_modified") or 0)
        source_info = f"{top.get('user') or '?'}@{top.get('host') or '?'}"
        findings.append(
            Finding(
                instance_id=inst.id,
                engine=inst.engine,
                biz=inst.biz,
                severity=severity,
                category="trx",
                rule_name="long_running_trx",
                summary=(
                    f"存在 {len(qualifying_trx)} 个长事务，最长持续 {max_dur:,}s "
                    f"(trx_rows_locked={rows_locked}, modified={rows_mod}, 来源={source_info})"
                ),
                metric_val=float(max_dur),
                source="direct",
                details={"transactions": qualifying_trx},
            )
        )

    # 4. Replication error details (replica only)
    if inst.role == "replica" and data.replica_statuses:
        for row in data.replica_statuses:
            channel = str(_get_ci(row, "Channel_Name") or "")
            io_running = str(_get_ci(row, "Replica_IO_Running", "Slave_IO_Running") or "")
            sql_running = str(_get_ci(row, "Replica_SQL_Running", "Slave_SQL_Running") or "")
            last_io_err = str(_get_ci(row, "Last_IO_Error") or "").strip()
            last_sql_err = str(_get_ci(row, "Last_SQL_Error") or "").strip()
            lag_raw = _get_ci(row, "Seconds_Behind_Source", "Seconds_Behind_Master")
            lag_val = float(lag_raw) if isinstance(lag_raw, (int, float)) else None
            gtid_exec = str(_get_ci(row, "Executed_Gtid_Set") or "").strip()

            ch_prefix = f"[channel={channel}] " if channel else ""
            if io_running.upper() != "YES" or sql_running.upper() != "YES":
                err_parts = []
                if last_io_err:
                    err_parts.append(f"IO_Error: {last_io_err}")
                if last_sql_err:
                    err_parts.append(f"SQL_Error: {last_sql_err}")
                err_text = " | ".join(err_parts) if err_parts else "无具体报错文本"
                findings.append(
                    Finding(
                        instance_id=inst.id,
                        engine=inst.engine,
                        biz=inst.biz,
                        severity="P0",
                        category="repl",
                        rule_name="repl_error_detail",
                        summary=f"{ch_prefix}复制线程异常 (IO={io_running}, SQL={sql_running})：{err_text}",
                        metric_val=lag_val,
                        source="direct",
                        details={
                            "channel": channel,
                            "io_running": io_running,
                            "sql_running": sql_running,
                            "last_io_error": last_io_err,
                            "last_sql_error": last_sql_err,
                            "seconds_behind": lag_val,
                            "executed_gtid_set": gtid_exec,
                        },
                    )
                )
            elif last_io_err or last_sql_err:
                err_text = " | ".join(
                    p for p in [
                        f"IO_Error: {last_io_err}" if last_io_err else "",
                        f"SQL_Error: {last_sql_err}" if last_sql_err else "",
                    ] if p
                )
                findings.append(
                    Finding(
                        instance_id=inst.id,
                        engine=inst.engine,
                        biz=inst.biz,
                        severity="P1",
                        category="repl",
                        rule_name="repl_error_detail",
                        summary=f"{ch_prefix}复制线程运行中但存在历史报错：{err_text}",
                        metric_val=lag_val,
                        source="direct",
                        details={
                            "channel": channel,
                            "io_running": io_running,
                            "sql_running": sql_running,
                            "last_io_error": last_io_err,
                            "last_sql_error": last_sql_err,
                            "seconds_behind": lag_val,
                            "executed_gtid_set": gtid_exec,
                        },
                    )
                )

    # 5. Optional SyncLink heartbeat_table lag check
    for hb in data.heartbeat_lags:
        link_id = str(hb.get("link_id") or "")
        hb_table = str(hb.get("table") or "")
        if hb.get("error"):
            findings.append(
                Finding(
                    instance_id=inst.id,
                    engine=inst.engine,
                    biz=inst.biz,
                    severity="P1",
                    category="repl",
                    rule_name="repl_heartbeat_lag",
                    summary=f"链路 `{link_id}` 心跳表 `{hb_table}` 检查失败：{hb['error']}",
                    source="direct",
                    details=hb,
                )
            )
            continue
        lag_raw = hb.get("lag_sec")
        if lag_raw is None:
            continue
        lag_sec = float(lag_raw)
        p0_thr = float(hb["p0"]) if hb.get("p0") is not None else 300.0
        p1_thr = float(hb["p1"]) if hb.get("p1") is not None else 30.0
        if lag_sec > p0_thr:
            sev = "P0"
        elif lag_sec > p1_thr:
            sev = "P1"
        else:
            continue
        findings.append(
            Finding(
                instance_id=inst.id,
                engine=inst.engine,
                biz=inst.biz,
                severity=sev,
                category="repl",
                rule_name="repl_heartbeat_lag",
                summary=f"链路 `{link_id}` 心跳表 `{hb_table}` 真实延迟 {lag_sec:.0f}s（P1>{p1_thr:.0f}s / P0>{p0_thr:.0f}s）",
                metric_val=lag_sec,
                source="direct",
                details=hb,
            )
        )

    return findings, snapshot


DirectFetcher = Callable[[Instance, int, bool], DirectCheckRawData]


class DirectMySQLCollector(BaseCollector):
    """Concurrent read-only MySQL collector with per-instance timeout/exception isolation."""

    def __init__(self, fetcher: DirectFetcher | None = None) -> None:
        self._fetcher = fetcher

    def collect(self, context: InspectContext) -> list[Finding]:
        direct_cfg = context.settings.get("direct_check") or {}
        max_workers = max(1, int(direct_cfg.get("max_workers", 16)))
        long_trx_p1_sec = int(direct_cfg.get("long_trx_p1_sec", 600))
        long_trx_p0_sec = int(direct_cfg.get("long_trx_p0_sec", 3600))
        always_fetch_replica = bool(direct_cfg.get("always_fetch_replica_status", True))
        sync_links_by_target = context.sync_links_by_target

        targets = [
            inst
            for inst in context.target_instances
            if inst.engine == "mysql" and inst.id not in context.down_instance_ids
        ]
        if not targets:
            return []

        lock = threading.Lock()
        all_findings: list[Finding] = []

        def _run_one(inst: Instance) -> list[Finding]:
            try:
                if self._fetcher is not None:
                    raw = self._fetcher(inst, long_trx_p1_sec, always_fetch_replica)
                else:
                    hb_links = [
                        lnk
                        for lnk in sync_links_by_target.get(inst.id) or []
                        if lnk.type == "mysql_repl" and lnk.heartbeat_table
                    ]
                    raw = _fetch_real_mysql_data(
                        inst, long_trx_p1_sec, always_fetch_replica, heartbeat_links=hb_links
                    )
                inst_findings, snapshot = analyze_direct_data(
                    inst,
                    raw,
                    long_trx_p1_sec=long_trx_p1_sec,
                    long_trx_p0_sec=long_trx_p0_sec,
                )
                with lock:
                    context.param_snapshots[inst.id] = snapshot
                return inst_findings
            except Exception as exc:
                # Never include credentials in logs or findings
                logger.warning("Direct check failed for %s (%s:%s): %s", inst.id, inst.host, inst.port, exc)
                return [
                    Finding(
                        instance_id=inst.id,
                        engine=inst.engine,
                        biz=inst.biz,
                        severity="P1",
                        category="alive",
                        rule_name="direct_connect_failed",
                        summary=f"通道 B 只读直连失败 ({inst.host}:{inst.port})：{exc}",
                        source="direct",
                    )
                ]

        with ThreadPoolExecutor(max_workers=min(max_workers, len(targets))) as executor:
            futures = [executor.submit(_run_one, inst) for inst in targets]
            for fut in as_completed(futures):
                all_findings.extend(fut.result())

        return all_findings
