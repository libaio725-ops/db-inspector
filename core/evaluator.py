"""Rule evaluator: baseline checks, param diffs, deduplication, and silences."""

from __future__ import annotations

from datetime import date, datetime

from core.models import EvaluationReport, Finding, InspectContext, SilenceRule
from core.store import BaseOpsStore, check_param_baseline, diff_param_snapshots

_SEVERITY_ORDER = {"P0": 0, "P1": 1, "INFO": 2}


def _deduplicate_findings(findings: list[Finding]) -> list[Finding]:
    """Deduplicate overlapping Channel A and Channel B replication thread alerts."""
    has_rich_repl_error: set[str] = {
        f.instance_id
        for f in findings
        if f.rule_name == "repl_error_detail" and f.severity == "P0"
    }
    has_prom_repl_stop: set[str] = {
        f.instance_id
        for f in findings
        if f.rule_name == "repl_thread_stopped" and f.severity == "P0"
    }

    deduped: list[Finding] = []
    restarted_ids = {
        f.instance_id
        for f in findings
        if f.rule_name == "mysql_recent_restart_12h"
    }
    for f in findings:
        if f.rule_name == "repl_thread_stopped" and f.instance_id in has_rich_repl_error:
            continue
        if f.rule_name == "repl_error_detail" and f.instance_id in has_prom_repl_stop:
            f.details.setdefault("correlated_rules", []).append("repl_thread_stopped")
        if f.rule_name == "cgroup_oom_kill_12h" and f.instance_id in restarted_ids:
            if not f.details.get("correlated_restart"):
                f.summary = f"{f.summary}（且实例近 12h 内发生过重启，高度确认为 OOMKill 导致）"
                f.details["correlated_restart"] = True
                f.details.setdefault("correlated_rules", []).append("mysql_recent_restart_12h")
        deduped.append(f)
    return deduped


def _apply_silences(
    findings: list[Finding],
    context: InspectContext,
    today: date,
) -> list[tuple[str, SilenceRule]]:
    expired_silences: list[tuple[str, SilenceRule]] = []
    instances_by_id = context.instances_by_id
    active_map: dict[tuple[str, str], SilenceRule] = {}

    for inst in context.target_instances:
        for silence in inst.silences:
            if today <= silence.expires_at:
                active_map[(inst.id, silence.rule)] = silence
            else:
                expired_silences.append((inst.id, silence))

    for f in findings:
        if f.instance_id not in instances_by_id:
            continue
        rule_match = active_map.get((f.instance_id, f.rule_name)) or active_map.get((f.instance_id, "*"))
        if rule_match is not None:
            f.silenced = True
            f.silence_reason = f"{rule_match.reason} (至 {rule_match.expires_at.isoformat()})"

    return expired_silences


def evaluate_inspection(
    context: InspectContext,
    store: BaseOpsStore,
    finished_at: datetime | None = None,
    today: date | None = None,
) -> EvaluationReport:
    """Evaluate raw findings, parameter baselines/diffs, silences, and summary KPIs."""
    eval_finished_at = finished_at or datetime.now()
    eval_today = today or eval_finished_at.date()
    findings: list[Finding] = list(context.raw_findings)
    instances_by_id = context.instances_by_id

    for inst_id, curr_snap in context.param_snapshots.items():
        inst = instances_by_id.get(inst_id)
        if inst is None:
            continue
        findings.extend(check_param_baseline(inst, curr_snap, context.baseline_vars))

        prev_snap = store.get_latest_param_snapshot(inst_id)
        diffs = diff_param_snapshots(prev_snap, curr_snap)
        if diffs:
            prev_ts = (
                prev_snap.collected_at.strftime("%Y-%m-%d %H:%M")
                if prev_snap and prev_snap.collected_at
                else "上次巡检"
            )
            diff_parts = [f"`{d.name}`: `{d.old_val}` -> `{d.new_val}`" for d in diffs]
            summary = f"参数较 {prev_ts} 发生变更：" + "；".join(diff_parts)
            findings.append(
                Finding(
                    instance_id=inst.id,
                    engine=inst.engine,
                    biz=inst.biz,
                    severity="P1",
                    category="param",
                    rule_name="param_drift",
                    summary=summary,
                    source="evaluator",
                    details={
                        "compared_to": prev_ts,
                        "diffs": [
                            {"name": d.name, "old_val": d.old_val, "new_val": d.new_val}
                            for d in diffs
                        ],
                    },
                )
            )

    findings = _deduplicate_findings(findings)
    expired_silences = _apply_silences(findings, context, eval_today)

    active_keys = [
        (f.instance_id, f.rule_name)
        for f in findings
        if not f.silenced and f.severity in ("P0", "P1")
    ]
    if active_keys:
        prev_counts = store.get_consecutive_counts(active_keys)
        for f in findings:
            if not f.silenced and f.severity in ("P0", "P1"):
                prev = prev_counts.get((f.instance_id, f.rule_name), 0)
                if prev >= 1:
                    f.details["consecutive_runs"] = prev + 1

    findings.sort(
        key=lambda f: (
            1 if f.silenced else 0,
            _SEVERITY_ORDER.get(f.severity, 9),
            f.biz,
            f.instance_id,
            f.category,
            f.rule_name,
        )
    )

    p0_count = sum(1 for f in findings if f.severity == "P0" and not f.silenced)
    p1_count = sum(1 for f in findings if f.severity == "P1" and not f.silenced)
    silenced_count = sum(1 for f in findings if f.silenced)
    missing_set = set(context.reconciliation.missing_in_prom)

    unhealthy_ids = {
        f.instance_id
        for f in findings
        if f.severity in ("P0", "P1") and not f.silenced and f.instance_id in instances_by_id
    }
    healthy_count = sum(
        1
        for inst in context.target_instances
        if inst.id not in unhealthy_ids and inst.id not in missing_set
    )

    return EvaluationReport(
        run_id=context.run_id,
        started_at=context.started_at,
        finished_at=eval_finished_at,
        total_instances=len(context.target_instances),
        healthy_count=healthy_count,
        p0_count=p0_count,
        p1_count=p1_count,
        silenced_count=silenced_count,
        missing_mon_count=len(missing_set),
        findings=findings,
        reconciliation=context.reconciliation,
        expired_silences=expired_silences,
        status="SUCCESS",
        is_partial_filter=context.is_partial_filter,
    )
