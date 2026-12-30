"""Report rendering: Markdown chat summary, PMM QAN links, and autoescaped HTML archive."""

from __future__ import annotations

from pathlib import Path
from typing import Any
from urllib.parse import quote

from jinja2 import Environment, FileSystemLoader, select_autoescape

from core.models import CATEGORY_LABELS, EvaluationReport, Finding, Instance

_TEMPLATES_DIR = Path(__file__).resolve().parent.parent / "templates"


def build_pmm_qan_url(
    inst: Instance | None,
    settings: dict[str, Any],
    start_at: Any = None,
    end_at: Any = None,
) -> str:
    """Build PMM 3 QAN deep link if instance has pmm_service_name configured."""
    if inst is None or not inst.pmm_service_name:
        return ""
    report_cfg = settings.get("report") or {}
    pmm_cfg = settings.get("pmm") or {}
    pmm_base = str(pmm_cfg.get("base_url") or report_cfg.get("pmm_base_url") or "").rstrip("/")
    if not pmm_base:
        return ""
    service = quote(inst.pmm_service_name, safe="")
    if start_at is not None and end_at is not None:
        from_ms = int(start_at.timestamp() * 1000)
        to_ms = int(end_at.timestamp() * 1000)
        return f"{pmm_base}/graph/d/pmm-qan/pmm-query-analytics?var-service_name={service}&from={from_ms}&to={to_ms}"
    return f"{pmm_base}/graph/d/pmm-qan/pmm-query-analytics?var-service_name={service}&from=now-12h&to=now"


def get_qan_link_for_finding(
    finding: Finding,
    instances_by_id: dict[str, Instance],
    settings: dict[str, Any],
    start_at: Any = None,
    end_at: Any = None,
) -> str:
    if finding.details.get("attach_qan_link") or finding.category == "slow":
        return build_pmm_qan_url(
            instances_by_id.get(finding.instance_id),
            settings,
            start_at=start_at,
            end_at=end_at,
        )
    return ""


def _category_label(category: str) -> str:
    return CATEGORY_LABELS.get(category, category)


def _format_chat_summary_cell(
    finding: Finding,
    instances_by_id: dict[str, Instance],
    settings: dict[str, Any],
    start_at: Any = None,
    end_at: Any = None,
) -> str:
    text = finding.summary.replace("|", "\\|").replace("\n", " ")
    consec = int(finding.details.get("consecutive_runs") or 0)
    if consec >= 2:
        text = f"{text} `[连续 {consec} 次未恢复]`"
    qan_url = get_qan_link_for_finding(
        finding, instances_by_id, settings, start_at=start_at, end_at=end_at
    )
    if qan_url:
        text = f"{text} [PMM QAN]({qan_url})"
    return text


def compute_report_rel_path(report: EvaluationReport) -> str:
    month_dir = report.started_at.strftime("%Y-%m")
    return f"{month_dir}/mysql_{report.run_id}.html"


def compute_report_url(report: EvaluationReport, settings: dict[str, Any]) -> str:
    report_cfg = settings.get("report") or {}
    base_url = str(report_cfg.get("base_url", "")).rstrip("/")
    if not base_url:
        return ""
    return f"{base_url}/{compute_report_rel_path(report)}"


def _report_title(instances_by_id: dict[str, Instance], report: EvaluationReport) -> str:
    engines = {inst.engine for inst in instances_by_id.values()} | {f.engine for f in report.findings}
    if engines and engines != {"mysql"}:
        return "异构数据库每日巡检摘要"
    return "MySQL 每日巡检摘要"


def render_markdown_summary(
    report: EvaluationReport,
    instances_by_id: dict[str, Instance],
    settings: dict[str, Any],
) -> str:
    report_cfg = settings.get("report") or {}
    max_p1 = int(report_cfg.get("max_p1_in_chat", 20))
    recon_total = len(report.reconciliation.missing_in_prom) + len(report.reconciliation.ghost_in_prom)
    title = _report_title(instances_by_id, report)

    engine_counts: dict[str, int] = {}
    for inst in instances_by_id.values():
        engine_counts[inst.engine] = engine_counts.get(inst.engine, 0) + 1
    engine_suffix = ""
    if len(engine_counts) > 1 or (engine_counts and "mysql" not in engine_counts):
        engine_suffix = "（" + " / ".join(f"{k}:{v}" for k, v in sorted(engine_counts.items())) + "）"

    lines: list[str] = [
        f"### {title}（{report.started_at.strftime('%Y-%m-%d %H:%M')}）",
        (
            f"- **总览**：纳管 `{report.total_instances}`{engine_suffix} | 正常 `{report.healthy_count}` | "
            f"**P0 异常 `{report.p0_count}`** | **P1 风险 `{report.p1_count}`** | "
            f"豁免 `{report.silenced_count}` | 资产对账异常 `{recon_total}`"
        ),
    ]
    if report.report_url:
        lines.append(f"- **完整 HTML 报告**：{report.report_url}")
    elif report.report_path:
        lines.append(f"- **完整 HTML 报告**：`{report.report_path}`")

    use_exact_window = bool((settings.get("pmm") or {}).get("enabled", False))
    qan_end = report.started_at if use_exact_window else None
    qan_start = None
    if use_exact_window:
        from datetime import timedelta
        lookback_h = float((settings.get("pmm") or {}).get("lookback_hours", 12))
        qan_start = report.started_at - timedelta(hours=lookback_h)

    p0_list = report.p0_findings
    if p0_list:
        lines.extend(
            [
                "",
                "#### 🔴 P0 异常（需立即核查）",
                "| 实例 | 业务 | 类别 | 详情 |",
                "| :--- | :--- | :--- | :--- |",
            ]
        )
        for f in p0_list:
            detail = _format_chat_summary_cell(f, instances_by_id, settings, start_at=qan_start, end_at=qan_end)
            lines.append(f"| `{f.instance_id}` | {f.biz or '-'} | {_category_label(f.category)} | {detail} |")

    p1_list = report.p1_findings
    if p1_list:
        lines.extend(
            [
                "",
                "#### 🟡 P1 亚健康与趋势风险（已收敛）",
                "| 实例 | 业务 | 类别 | 详情 |",
                "| :--- | :--- | :--- | :--- |",
            ]
        )
        for f in p1_list[:max_p1]:
            detail = _format_chat_summary_cell(f, instances_by_id, settings, start_at=qan_start, end_at=qan_end)
            lines.append(f"| `{f.instance_id}` | {f.biz or '-'} | {_category_label(f.category)} | {detail} |")
        if len(p1_list) > max_p1:
            overflow = len(p1_list) - max_p1
            lines.append(f"> 其余 **{overflow}** 条 P1 风险已折叠，请点击完整 HTML 报告查看。")

    if not p0_list and not p1_list:
        lines.extend(["", "✅ 本次巡检未发现未豁免的 P0 / P1 异常。"])

    if recon_total > 0:
        lines.extend(["", "#### 🔍 资产与监控对账"])
        if report.reconciliation.missing_in_prom:
            missing_str = "、".join(f"`{i}`" for i in report.reconciliation.missing_in_prom)
            lines.append(f"- **漏加监控（YAML 有、Prometheus 无）**：{missing_str}")
        if report.reconciliation.ghost_in_prom:
            ghost_str = "、".join(f"`{i}`" for i in report.reconciliation.ghost_in_prom)
            lines.append(f"- **幽灵实例（Prometheus 有、YAML 无）**：{ghost_str}（请确认是否已下线）")

    if report.expired_silences:
        lines.extend(["", "#### ⏰ 已过期白名单提醒"])
        for inst_id, s in report.expired_silences:
            lines.append(f"- `{inst_id}` / `{s.rule}` 已于 `{s.expires_at.isoformat()}` 过期（{s.reason}）")

    return "\n".join(lines) + "\n"


def write_html_report(
    report: EvaluationReport,
    instances_by_id: dict[str, Instance],
    settings: dict[str, Any],
    output_dir: Path,
) -> Path:
    env = Environment(
        loader=FileSystemLoader(str(_TEMPLATES_DIR)),
        autoescape=select_autoescape(["html", "xml", "j2"]),
        trim_blocks=True,
        lstrip_blocks=True,
    )
    template = env.get_template("report.html.j2")

    use_exact_window = bool((settings.get("pmm") or {}).get("enabled", False))
    qan_end = report.started_at if use_exact_window else None
    qan_start = None
    if use_exact_window:
        from datetime import timedelta
        lookback_h = float((settings.get("pmm") or {}).get("lookback_hours", 12))
        qan_start = report.started_at - timedelta(hours=lookback_h)

    finding_rows = [
        {
            "finding": f,
            "category_label": _category_label(f.category),
            "qan_url": get_qan_link_for_finding(
                f, instances_by_id, settings, start_at=qan_start, end_at=qan_end
            ),
        }
        for f in report.findings
    ]
    biz_list = sorted({f.biz for f in report.findings if f.biz})
    engine_list = sorted({f.engine for f in report.findings if f.engine})
    duration_sec = max(0.0, (report.finished_at - report.started_at).total_seconds())

    html = template.render(
        report=report,
        report_title=_report_title(instances_by_id, report),
        finding_rows=finding_rows,
        biz_list=biz_list,
        engine_list=engine_list,
        duration_sec=duration_sec,
        category_labels=CATEGORY_LABELS,
        recon_total=len(report.reconciliation.missing_in_prom) + len(report.reconciliation.ghost_in_prom),
    )

    rel_path = compute_report_rel_path(report)
    out_path = output_dir / rel_path
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(html, encoding="utf-8")
    report.report_path = str(out_path)
    if not report.report_url:
        report.report_url = compute_report_url(report, settings)
    return out_path
