"""Weekly offline MySQL 5.7-safe auto-increment overflow inspector.

Per docs/design/v1-mysql-mvp.md Section 4.2 Warning:
- Never executed during --mode daily runs.
- Always skips MySQL 5.7 primaries to avoid .frm open storms / table_open_cache churn.
- Enforces max_tables circuit breaker (default 2000) before scanning columns.
"""

from __future__ import annotations

import logging
import re
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any, Callable

import pymysql

from collectors.base import BaseCollector
from core.config_loader import resolve_secret
from core.models import Finding, InspectContext, Instance

logger = logging.getLogger(__name__)

_SIGNED_MAX: dict[str, int] = {
    "tinyint": 127,
    "smallint": 32_767,
    "mediumint": 8_388_607,
    "int": 2_147_483_647,
    "bigint": 9_223_372_036_854_775_807,
}

_UNSIGNED_MAX: dict[str, int] = {
    "tinyint": 255,
    "smallint": 65_535,
    "mediumint": 16_777_215,
    "int": 4_294_967_295,
    "bigint": 18_446_744_073_709_551_615,
}

_SYSTEM_SCHEMAS = "('mysql', 'information_schema', 'performance_schema', 'sys')"
_SQL_TABLE_COUNT = (
    f"SELECT COUNT(*) AS cnt FROM information_schema.TABLES "
    f"WHERE TABLE_SCHEMA NOT IN {_SYSTEM_SCHEMAS}"
)
_SQL_AUTOINC_COLUMNS = (
    f"SELECT t.TABLE_SCHEMA, t.TABLE_NAME, t.AUTO_INCREMENT, "
    f"c.COLUMN_NAME, c.DATA_TYPE, c.COLUMN_TYPE "
    f"FROM information_schema.TABLES t "
    f"JOIN information_schema.COLUMNS c "
    f"  ON t.TABLE_SCHEMA = c.TABLE_SCHEMA AND t.TABLE_NAME = c.TABLE_NAME "
    f"WHERE t.TABLE_SCHEMA NOT IN {_SYSTEM_SCHEMAS} "
    f"  AND t.AUTO_INCREMENT IS NOT NULL "
    f"  AND c.EXTRA LIKE '%auto_increment%'"
)


def max_value_for_column(data_type: str, column_type: str) -> int | None:
    dt = str(data_type or "").strip().lower()
    ct = str(column_type or "").strip().lower()
    is_unsigned = bool(re.search(r"\bunsigned\b", ct))
    table = _UNSIGNED_MAX if is_unsigned else _SIGNED_MAX
    return table.get(dt)


def analyze_autoinc_rows(
    inst: Instance,
    rows: list[dict[str, Any]],
    p1_pct: float = 75.0,
    p0_pct: float = 85.0,
) -> list[Finding]:
    findings: list[Finding] = []
    for row in rows:
        schema = str(row.get("TABLE_SCHEMA") or "")
        tbl = str(row.get("TABLE_NAME") or "")
        col = str(row.get("COLUMN_NAME") or "")
        data_type = str(row.get("DATA_TYPE") or "")
        col_type = str(row.get("COLUMN_TYPE") or "")
        auto_inc_raw = row.get("AUTO_INCREMENT")
        if auto_inc_raw is None:
            continue
        auto_inc = int(auto_inc_raw)
        max_val = max_value_for_column(data_type, col_type)
        if not max_val or max_val <= 0:
            continue
        pct = (auto_inc / max_val) * 100.0
        if pct > p0_pct:
            sev = "P0"
        elif pct > p1_pct:
            sev = "P1"
        else:
            continue
        findings.append(
            Finding(
                instance_id=inst.id,
                engine=inst.engine,
                biz=inst.biz,
                severity=sev,
                category="disk",
                rule_name="autoinc_usage_high",
                summary=(
                    f"表 `{schema}.{tbl}.{col}` ({col_type}) 自增水位已达 {pct:.2f}% "
                    f"(当前 {auto_inc:,} / 上限 {max_val:,})"
                ),
                metric_val=round(pct, 2),
                source="autoinc",
                details={
                    "schema": schema,
                    "table": tbl,
                    "column": col,
                    "column_type": col_type,
                    "auto_increment": auto_inc,
                    "max_value": max_val,
                    "usage_pct": round(pct, 2),
                },
            )
        )
    return findings


AutoIncFetcher = Callable[[Instance, int], tuple[int, list[dict[str, Any]]]]


def _fetch_real_autoinc(inst: Instance, max_tables: int) -> tuple[int, list[dict[str, Any]]]:
    password = resolve_secret(inst.credential_ref)
    conn = pymysql.connect(
        host=inst.host,
        port=inst.port,
        user=inst.user,
        password=password,
        connect_timeout=inst.connect_timeout,
        read_timeout=max(inst.read_timeout, 15),
        charset="utf8mb4",
        cursorclass=pymysql.cursors.DictCursor,
        autocommit=True,
    )
    try:
        with conn.cursor() as cur:
            cur.execute(_SQL_TABLE_COUNT)
            cnt = int((cur.fetchone() or {}).get("cnt") or 0)
            if cnt > max_tables:
                return cnt, []
            cur.execute(_SQL_AUTOINC_COLUMNS)
            return cnt, list(cur.fetchall() or [])
    finally:
        conn.close()


class MySQLAutoIncCollector(BaseCollector):
    """Offline weekly auto-increment scanner with strict MySQL 5.7 primary protection."""

    def __init__(
        self,
        fetcher: AutoIncFetcher | None = None,
        allow_primary: bool = False,
        max_tables: int = 2000,
        p1_pct: float = 75.0,
        p0_pct: float = 85.0,
    ) -> None:
        self._fetcher = fetcher or _fetch_real_autoinc
        self.allow_primary = allow_primary
        self.max_tables = max_tables
        self.p1_pct = p1_pct
        self.p0_pct = p0_pct

    def collect(self, context: InspectContext) -> list[Finding]:
        targets = [
            inst
            for inst in context.target_instances
            if inst.engine in ("mysql", "rds_mysql") and inst.id not in context.down_instance_ids
        ]
        if not targets:
            return []

        findings: list[Finding] = []
        scan_list: list[Instance] = []
        for inst in targets:
            is_57 = inst.version.startswith("5.7")
            if inst.role == "primary" and is_57:
                findings.append(
                    Finding(
                        instance_id=inst.id,
                        engine=inst.engine,
                        biz=inst.biz,
                        severity="INFO",
                        category="meta",
                        rule_name="autoinc_skipped_57_primary",
                        summary="为防止 MySQL 5.7 主库 `.frm` 打开风暴，已强制跳过自增水位扫描（仅在从库执行）",
                        source="autoinc",
                    )
                )
                continue
            if inst.role == "primary" and not self.allow_primary:
                findings.append(
                    Finding(
                        instance_id=inst.id,
                        engine=inst.engine,
                        biz=inst.biz,
                        severity="INFO",
                        category="meta",
                        rule_name="autoinc_skipped_primary",
                        summary="默认跳过主库自增水位扫描（如需扫描非 5.7 主库请显式传 --allow-primary-autoinc）",
                        source="autoinc",
                    )
                )
                continue
            scan_list.append(inst)

        if not scan_list:
            return findings

        def _run_one(inst: Instance) -> list[Finding]:
            try:
                table_cnt, rows = self._fetcher(inst, self.max_tables)
                if table_cnt > self.max_tables:
                    return [
                        Finding(
                            instance_id=inst.id,
                            engine=inst.engine,
                            biz=inst.biz,
                            severity="INFO",
                            category="meta",
                            rule_name="autoinc_skipped_large_instance",
                            summary=f"业务表数量 {table_cnt:,} 超过熔断阈值 {self.max_tables:,}，已自动跳过全库自增扫描",
                            metric_val=float(table_cnt),
                            source="autoinc",
                        )
                    ]
                return analyze_autoinc_rows(inst, rows, p1_pct=self.p1_pct, p0_pct=self.p0_pct)
            except Exception as exc:
                logger.warning("Auto-increment check failed for %s: %s", inst.id, exc)
                return [
                    Finding(
                        instance_id=inst.id,
                        engine=inst.engine,
                        biz=inst.biz,
                        severity="P1",
                        category="meta",
                        rule_name="autoinc_check_failed",
                        summary=f"自增水位扫描失败 ({inst.host}:{inst.port})：{exc}",
                        source="autoinc",
                    )
                ]

        with ThreadPoolExecutor(max_workers=min(8, len(scan_list))) as executor:
            futures = [executor.submit(_run_one, inst) for inst in scan_list]
            for fut in as_completed(futures):
                findings.extend(fut.result())

        return findings
