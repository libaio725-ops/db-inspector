"""Multi-provider Webhook notifier (wecom / dingtalk / feishu / generic)."""

from __future__ import annotations

import logging
from typing import Any

import requests

from core.config_loader import resolve_secret
from core.models import EvaluationReport

logger = logging.getLogger(__name__)


def build_webhook_payload(
    provider: str,
    markdown_text: str,
    report: EvaluationReport,
) -> dict[str, Any]:
    kind = provider.strip().lower()
    if kind == "wecom":
        return {"msgtype": "markdown", "markdown": {"content": markdown_text}}
    if kind == "dingtalk":
        return {
            "msgtype": "markdown",
            "markdown": {
                "title": f"MySQL 巡检摘要 (P0:{report.p0_count} P1:{report.p1_count})",
                "text": markdown_text,
            },
        }
    if kind == "feishu":
        return {
            "msg_type": "interactive",
            "card": {
                "header": {
                    "title": {
                        "tag": "plain_text",
                        "content": f"MySQL 每日巡检摘要（P0:{report.p0_count} / P1:{report.p1_count}）",
                    },
                    "template": "red" if report.p0_count > 0 else ("orange" if report.p1_count > 0 else "green"),
                },
                "elements": [{"tag": "markdown", "content": markdown_text}],
            },
        }
    return {
        "run_id": report.run_id,
        "status": report.status,
        "total_instances": report.total_instances,
        "healthy_count": report.healthy_count,
        "p0_count": report.p0_count,
        "p1_count": report.p1_count,
        "missing_mon_count": report.missing_mon_count,
        "report_url": report.report_url,
        "markdown": markdown_text,
    }


def send_notification(
    markdown_text: str,
    report: EvaluationReport,
    settings: dict[str, Any],
) -> bool:
    notify_cfg = settings.get("notify") or {}
    if not notify_cfg.get("enabled", False):
        return False

    webhook_url = resolve_secret(notify_cfg.get("webhook_url_ref"))
    if not webhook_url:
        logger.warning("Notification enabled but webhook URL is empty; skipping send.")
        return False

    provider = str(notify_cfg.get("provider", "generic"))
    timeout_sec = int(notify_cfg.get("timeout_sec", 10))
    payload = build_webhook_payload(provider, markdown_text, report)

    try:
        resp = requests.post(webhook_url, json=payload, timeout=timeout_sec)
        resp.raise_for_status()
        logger.info("Sent %s notification successfully (HTTP %s).", provider, resp.status_code)
        return True
    except requests.RequestException as exc:
        logger.error("Failed to send %s notification: %s", provider, exc)
        return False
