"""YAML configuration loader with environment expansion and .local.yaml overrides."""

from __future__ import annotations

import os
import re
from datetime import date
from pathlib import Path
from typing import Any

import yaml

from core.models import Instance, PromRule, SilenceRule, SyncLink

_ENV_PATTERN = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}")


def expand_env_vars(value: Any) -> Any:
    """Recursively expand ${VAR} and ${VAR:-default} in YAML-loaded values."""
    if isinstance(value, str):
        def _replace(match: re.Match[str]) -> str:
            var_name = match.group(1)
            default_val = match.group(2) if match.group(2) is not None else ""
            return os.environ.get(var_name, default_val)

        return _ENV_PATTERN.sub(_replace, value)
    if isinstance(value, list):
        return [expand_env_vars(item) for item in value]
    if isinstance(value, dict):
        return {k: expand_env_vars(v) for k, v in value.items()}
    return value


def resolve_secret(ref: str | None, default: str = "") -> str:
    """Resolve credential references such as 'env:VAR_NAME' without logging secrets."""
    if not ref:
        return default
    if ref.startswith("env:"):
        var_name = ref[4:].strip()
        if not var_name:
            return default
        return os.environ.get(var_name, default)
    return ref


def _pick_config_file(config_dir: Path, stem: str) -> Path:
    local_path = config_dir / f"{stem}.local.yaml"
    if local_path.exists():
        return local_path
    return config_dir / f"{stem}.yaml"


def _load_yaml_file(path: Path) -> dict[str, Any]:
    if not path.exists():
        raise FileNotFoundError(f"Configuration file not found: {path}")
    with path.open("r", encoding="utf-8") as fh:
        raw = yaml.safe_load(fh) or {}
    if not isinstance(raw, dict):
        raise ValueError(f"Expected a YAML mapping in {path}")
    return expand_env_vars(raw)


def _parse_date(raw_val: Any, ctx: str) -> date:
    if isinstance(raw_val, date):
        return raw_val
    if isinstance(raw_val, str):
        return date.fromisoformat(raw_val.strip())
    raise ValueError(f"Invalid expires_at date '{raw_val}' in {ctx}")


def load_instances(path: Path) -> list[Instance]:
    data = _load_yaml_file(path)
    defaults = data.get("defaults") or {}
    raw_items = data.get("instances") or []
    instances: list[Instance] = []
    seen_ids: set[str] = set()

    for idx, item in enumerate(raw_items):
        inst_id = str(item["id"]).strip()
        if not inst_id:
            raise ValueError(f"Empty instance id at index {idx} in {path}")
        if inst_id in seen_ids:
            raise ValueError(f"Duplicate instance id '{inst_id}' in {path}")
        seen_ids.add(inst_id)

        silences: list[SilenceRule] = []
        for s_item in item.get("silences") or []:
            silences.append(
                SilenceRule(
                    rule=str(s_item["rule"]).strip(),
                    reason=str(s_item.get("reason", "")).strip(),
                    expires_at=_parse_date(s_item["expires_at"], f"{inst_id}.silences"),
                )
            )

        known_inst_keys = {
            "id", "engine", "version", "role", "semi_sync", "env", "biz",
            "host", "port", "prom_mysql_instance", "prom_instance", "prom_node_instance",
            "data_mount", "user", "credential_ref", "connect_timeout",
            "read_timeout", "pmm_service_name", "systemd_unit", "silences",
        }
        extra_inst = {k: v for k, v in item.items() if k not in known_inst_keys}
        prom_inst_lbl = item.get("prom_mysql_instance") or item.get("prom_instance") or f"{item['host']}:9104"

        instances.append(
            Instance(
                id=inst_id,
                engine=str(item.get("engine", "mysql")).strip(),
                version=str(item.get("version", "")).strip(),
                role=str(item.get("role", "standalone")).strip(),
                semi_sync=bool(item.get("semi_sync", False)),
                env=str(item.get("env", "prod")).strip(),
                biz=str(item.get("biz", "")).strip(),
                host=str(item["host"]).strip(),
                port=int(item.get("port", 3306)),
                prom_mysql_instance=str(prom_inst_lbl).strip(),
                prom_node_instance=str(
                    item.get("prom_node_instance", f"{item['host']}:9100")
                ).strip(),
                data_mount=str(item.get("data_mount", defaults.get("data_mount", "/data"))).strip(),
                user=str(item.get("user", defaults.get("user", "db_inspect"))).strip(),
                credential_ref=str(
                    item.get("credential_ref", defaults.get("credential_ref", "env:DB_INSPECT_DEFAULT_PWD"))
                ).strip(),
                connect_timeout=int(item.get("connect_timeout", defaults.get("connect_timeout", 3))),
                read_timeout=int(item.get("read_timeout", defaults.get("read_timeout", 5))),
                pmm_service_name=str(item.get("pmm_service_name", "")).strip(),
                systemd_unit=str(item.get("systemd_unit", "")).strip(),
                silences=silences,
                extra=extra_inst,
            )
        )
    return instances


def load_sync_links(path: Path, valid_instance_ids: set[str]) -> list[SyncLink]:
    if not path.exists():
        return []
    data = _load_yaml_file(path)
    links: list[SyncLink] = []
    seen_ids: set[str] = set()
    known_link_keys = {
        "id", "type", "source_id", "target_id", "channel",
        "max_lag_p1_sec", "max_lag_p0_sec", "heartbeat_table",
    }

    for item in data.get("sync_links") or []:
        link_id = str(item["id"]).strip()
        if link_id in seen_ids:
            raise ValueError(f"Duplicate sync_link id '{link_id}' in {path}")
        seen_ids.add(link_id)

        source_id = str(item["source_id"]).strip()
        target_id = str(item["target_id"]).strip()
        if source_id not in valid_instance_ids:
            raise ValueError(f"sync_link '{link_id}' references unknown source_id '{source_id}'")
        if target_id not in valid_instance_ids:
            raise ValueError(f"sync_link '{link_id}' references unknown target_id '{target_id}'")

        extra_link = {k: v for k, v in item.items() if k not in known_link_keys}

        links.append(
            SyncLink(
                id=link_id,
                type=str(item.get("type", "mysql_repl")).strip(),
                source_id=source_id,
                target_id=target_id,
                channel=str(item.get("channel", "")).strip(),
                max_lag_p1_sec=(
                    float(item["max_lag_p1_sec"]) if item.get("max_lag_p1_sec") is not None else None
                ),
                max_lag_p0_sec=(
                    float(item["max_lag_p0_sec"]) if item.get("max_lag_p0_sec") is not None else None
                ),
                heartbeat_table=str(item.get("heartbeat_table", "")).strip(),
                extra=extra_link,
            )
        )
    return links


def load_rules(path: Path) -> list[PromRule]:
    data = _load_yaml_file(path)
    rules: list[PromRule] = []
    for item in data.get("rules") or []:
        rules.append(
            PromRule(
                name=str(item["name"]).strip(),
                category=str(item["category"]).strip(),
                title=str(item.get("title", item["name"])).strip(),
                target=str(item.get("target", "mysql")).strip(),
                promql=str(item["promql"]).strip(),
                mode=str(item.get("mode", "threshold")).strip(),
                op=str(item.get("op", ">")).strip(),
                p1=float(item["p1"]) if item.get("p1") is not None else None,
                p0=float(item["p0"]) if item.get("p0") is not None else None,
                severity=str(item.get("severity", "P1")).strip(),
                unit=str(item.get("unit", "")).strip(),
                summary_template=str(item.get("summary_template", "")).strip(),
                mount_filter=str(item.get("mount_filter", "")).strip(),
                match_unit=bool(item.get("match_unit", False)),
                only_roles=[str(r).strip() for r in (item.get("only_roles") or [])],
                require_semi_sync=bool(item.get("require_semi_sync", False)),
                use_sync_link_thresholds=bool(item.get("use_sync_link_thresholds", False)),
                attach_qan_link=bool(item.get("attach_qan_link", False)),
                enabled=bool(item.get("enabled", True)),
            )
        )
    return rules


def load_all_configs(
    config_dir: Path,
    settings_path: Path | None = None,
) -> tuple[dict[str, Any], list[Instance], list[SyncLink], list[PromRule], dict[str, Any]]:
    settings_file = settings_path or _pick_config_file(config_dir, "settings")
    instances_file = _pick_config_file(config_dir, "instances")
    sync_links_file = _pick_config_file(config_dir, "sync_links")
    rules_file = _pick_config_file(config_dir, "rules")
    baseline_file = _pick_config_file(config_dir, "baseline_vars")

    settings = _load_yaml_file(settings_file)
    instances = load_instances(instances_file)
    sync_links = load_sync_links(sync_links_file, {inst.id for inst in instances})
    rules = load_rules(rules_file)
    baseline_vars = _load_yaml_file(baseline_file)
    return settings, instances, sync_links, rules, baseline_vars
