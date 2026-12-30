"""Dead-letter heartbeat writer for node_exporter textfile collector & Pushgateway."""

from __future__ import annotations

import logging
import os
import time
from pathlib import Path
from typing import Any

import requests

from core.models import EvaluationReport

logger = logging.getLogger(__name__)


def format_heartbeat_metrics(
    report: EvaluationReport,
    duration_sec: float,
    engine: str = "mysql",
    now_ts: int | None = None,
) -> str:
    ts = int(time.time()) if now_ts is None else int(now_ts)
    lines = [
        "# HELP db_inspector_last_success_timestamp Unix timestamp of last successful inspection run.",
        "# TYPE db_inspector_last_success_timestamp gauge",
        f'db_inspector_last_success_timestamp{{engine="{engine}"}} {ts}',
        "# HELP db_inspector_last_run_duration_seconds Duration of the last inspection run in seconds.",
        "# TYPE db_inspector_last_run_duration_seconds gauge",
        f'db_inspector_last_run_duration_seconds{{engine="{engine}"}} {duration_sec:.2f}',
        "# HELP db_inspector_last_p0_count Unsilenced P0 findings count from the last run.",
        "# TYPE db_inspector_last_p0_count gauge",
        f'db_inspector_last_p0_count{{engine="{engine}"}} {report.p0_count}',
        "# HELP db_inspector_last_p1_count Unsilenced P1 findings count from the last run.",
        "# TYPE db_inspector_last_p1_count gauge",
        f'db_inspector_last_p1_count{{engine="{engine}"}} {report.p1_count}',
    ]
    return "\n".join(lines) + "\n"


def write_textfile_atomic(target_path: Path, content: str) -> None:
    target_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target_path.with_suffix(target_path.suffix + ".tmp")
    tmp_path.write_text(content, encoding="utf-8")
    os.replace(tmp_path, target_path)


def write_heartbeat(
    report: EvaluationReport,
    duration_sec: float,
    settings: dict[str, Any],
    override_textfile: Path | None = None,
    engine: str = "mysql",
) -> Path | None:
    hb_cfg = settings.get("heartbeat") or {}
    if override_textfile is None and not hb_cfg.get("enabled", False):
        return None

    content = format_heartbeat_metrics(report, duration_sec, engine=engine)
    written_path: Path | None = None

    textfile_target = override_textfile or (
        Path(hb_cfg["textfile_path"]) if hb_cfg.get("textfile_path") else None
    )
    if textfile_target is not None:
        write_textfile_atomic(textfile_target, content)
        written_path = textfile_target
        logger.info("Wrote heartbeat metrics to %s", textfile_target)

    push_url = str(hb_cfg.get("pushgateway_url", "")).rstrip("/")
    if override_textfile is None and push_url:
        endpoint = f"{push_url}/metrics/job/db_inspector/engine/{engine}"
        try:
            resp = requests.post(endpoint, data=content.encode("utf-8"), timeout=10)
            resp.raise_for_status()
            logger.info("Pushed heartbeat metrics to Pushgateway.")
        except requests.RequestException as exc:
            logger.error("Failed to push heartbeat metrics to Pushgateway: %s", exc)

    return written_path
