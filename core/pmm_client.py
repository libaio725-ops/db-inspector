"""Percona PMM 3 REST client for service inventory reconciliation and QAN Top SQL enrichment."""

from __future__ import annotations

import logging
import math
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

import requests
import urllib3

from core.config_loader import resolve_secret

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class QANQueryStat:
    query_id: str
    fingerprint: str
    num_queries: int
    query_time_sum_sec: float
    query_time_avg_ms: float


def _to_rfc3339(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _safe_float(val: Any, default: float = 0.0) -> float:
    try:
        num = float(val)
    except (TypeError, ValueError):
        return default
    if math.isnan(num) or math.isinf(num):
        return default
    return num


class PMMClient:
    """Thin PMM 3 HTTP client supporting Basic Auth or Bearer API tokens."""

    def __init__(
        self,
        base_url: str,
        auth_mode: str = "basic",
        user: str = "admin",
        password: str = "",
        bearer_token: str = "",
        verify_tls: bool = False,
        timeout_sec: int = 5,
        session: requests.Session | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.auth_mode = auth_mode.strip().lower()
        self.user = user
        self.password = password
        self.bearer_token = bearer_token
        self.verify_tls = verify_tls
        self.timeout_sec = timeout_sec
        self.session = session or requests.Session()
        if not self.verify_tls:
            urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

    @classmethod
    def from_settings(cls, settings: dict[str, Any]) -> PMMClient:
        pmm_cfg = settings.get("pmm") or {}
        report_cfg = settings.get("report") or {}
        base_url = str(pmm_cfg.get("base_url") or report_cfg.get("pmm_base_url") or "").strip()
        return cls(
            base_url=base_url,
            auth_mode=str(pmm_cfg.get("auth_mode", "basic")),
            user=str(pmm_cfg.get("user", "admin")),
            password=resolve_secret(pmm_cfg.get("password_ref")),
            bearer_token=resolve_secret(pmm_cfg.get("token_ref")),
            verify_tls=bool(pmm_cfg.get("verify_tls", False)),
            timeout_sec=int(pmm_cfg.get("timeout_sec", 5)),
        )

    def _headers(self) -> dict[str, str]:
        headers: dict[str, str] = {"Content-Type": "application/json"}
        if self.auth_mode == "bearer" and self.bearer_token:
            headers["Authorization"] = f"Bearer {self.bearer_token}"
        return headers

    def _auth(self) -> tuple[str, str] | None:
        if self.auth_mode == "basic" and self.user:
            return (self.user, self.password)
        return None

    def _post_json(self, path: str, body: dict[str, Any]) -> dict[str, Any]:
        url = f"{self.base_url}{path}"
        resp = self.session.post(
            url,
            json=body,
            headers=self._headers(),
            auth=self._auth(),
            verify=self.verify_tls,
            timeout=self.timeout_sec,
        )
        resp.raise_for_status()
        return dict(resp.json() or {})

    def _get_json(self, path: str) -> dict[str, Any]:
        url = f"{self.base_url}{path}"
        resp = self.session.get(
            url,
            headers=self._headers(),
            auth=self._auth(),
            verify=self.verify_tls,
            timeout=self.timeout_sec,
        )
        resp.raise_for_status()
        return dict(resp.json() or {})

    def list_mysql_services(self) -> set[str]:
        """Return registered MySQL service names from PMM 3 Inventory API (with PMM 2 fallback)."""
        try:
            payload = self._get_json("/v1/inventory/services")
            services = payload.get("mysql") or []
            if isinstance(services, list):
                names = {
                    str(item.get("service_name") or item.get("name") or "").strip()
                    for item in services
                    if isinstance(item, dict)
                }
                names.discard("")
                return names
        except requests.HTTPError as exc:
            if exc.response is None or exc.response.status_code not in (404, 405):
                raise

        payload = self._post_json("/v1/inventory/Services/List", {})
        services = payload.get("mysql") or []
        names = {
            str(item.get("service_name") or "").strip()
            for item in services
            if isinstance(item, dict)
        }
        names.discard("")
        return names

    def get_top_slow_queries(
        self,
        service_name: str,
        start_time: datetime,
        end_time: datetime,
        limit: int = 3,
    ) -> list[QANQueryStat]:
        """Fetch top slow SQL fingerprints for a service from PMM 3 QAN API (with PMM 2 fallback)."""
        body_v3 = {
            "period_start_from": _to_rfc3339(start_time),
            "period_start_to": _to_rfc3339(end_time),
            "group_by": "queryid",
            "labels": [{"key": "service_name", "value": [service_name]}],
            "columns": ["num_queries", "query_time"],
            "main_metric": "query_time",
            "order_by": "-query_time",
            "limit": int(limit),
            "offset": 0,
        }
        try:
            payload = self._post_json("/v1/qan/metrics:getReport", body_v3)
            return self._parse_qan_rows(payload)
        except requests.HTTPError as exc:
            if exc.response is None or exc.response.status_code not in (404, 405):
                raise

        body_v2 = {
            "columns": ["load", "num_queries", "query_time"],
            "filter_by": "",
            "filters": [{"type": "EQUAL", "key": "service_name", "value": service_name}],
            "group_by": "queryid",
            "order_by": "-load",
            "page_size": int(limit),
            "period_start_from": _to_rfc3339(start_time),
            "period_start_to": _to_rfc3339(end_time),
        }
        payload = self._post_json("/v0/qan/ObjectDetails/GetMetrics", body_v2)
        return self._parse_qan_rows(payload)

    @staticmethod
    def _parse_qan_rows(payload: dict[str, Any]) -> list[QANQueryStat]:
        rows = payload.get("rows") or []
        stats: list[QANQueryStat] = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            fp = str(row.get("fingerprint") or row.get("example") or "")
            qid = str(row.get("dimension") or row.get("queryid") or row.get("query_id") or "")
            if fp == "TOTAL" or (not qid and not fp):
                continue
            metrics = row.get("metrics") or {}
            qt_stats = ((metrics.get("query_time") or {}).get("stats") or {})
            nq_stats = ((metrics.get("num_queries") or {}).get("stats") or {})

            num_q = int(_safe_float(row.get("num_queries") or nq_stats.get("sum") or row.get("num_queries_cnt"), 0.0))
            qt_sum = _safe_float(qt_stats.get("sum") or row.get("query_time_sum") or row.get("sum"), 0.0)
            qt_avg_raw = qt_stats.get("avg")
            if qt_avg_raw is not None:
                qt_avg_sec = _safe_float(qt_avg_raw, 0.0)
                qt_avg_ms = qt_avg_sec * 1000.0 if qt_avg_sec > 0 else ((qt_sum / num_q * 1000.0) if num_q > 0 else 0.0)
            else:
                qt_avg_ms = (qt_sum / num_q * 1000.0) if num_q > 0 else 0.0

            stats.append(
                QANQueryStat(
                    query_id=qid,
                    fingerprint=fp[:300],
                    num_queries=num_q,
                    query_time_sum_sec=round(qt_sum, 3),
                    query_time_avg_ms=round(qt_avg_ms, 2),
                )
            )
        return stats
