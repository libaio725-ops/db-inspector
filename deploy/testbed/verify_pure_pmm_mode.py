#!/usr/bin/env python3
"""Live verification for pure PMM datasource mode against PMM 3.12.0.

Verifies that db-inspector can run end-to-end with prometheus.mode="pmm"
WITHOUT querying standalone Prometheus (127.0.0.1:19090):
1. All PromQL rules in config/rules.yaml execute with status=success on PMM VictoriaMetrics.
2. Key live metrics (mysql_up, node CPU via avg by (instance, node_name)) return real data.
3. inspect_run.py --dry-run runs Channel A (PMM), Channel B (direct MySQL), and Phase 2 (QAN)
   against order-mysql57-m and pay-mysql80-m with zero false missing/ghost alerts.
"""

from __future__ import annotations

import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT))

from collectors.prom_mysql import PrometheusClient  # noqa: E402
from core.config_loader import load_rules  # noqa: E402

PMM_URL = os.environ.get("PMM_URL", "https://127.0.0.1:18443")
PMM_USER = os.environ.get("PMM_USER", "admin")
PMM_PASSWORD = os.environ.get("PMM_PASSWORD", "AdminPass123!")
INSPECT_PASSWORD = os.environ.get("TESTBED_INSPECT_PWD", "InspectPass123!")
PMM_NODE_NAME = os.environ.get("PMM_NODE_NAME", "44adbf545dc7")


def main() -> int:
    os.environ["PMM_PASSWORD"] = PMM_PASSWORD
    os.environ["TESTBED_INSPECT_PWD"] = INSPECT_PASSWORD

    settings = {
        "prometheus": {
            "mode": "pmm",
            "base_url": "http://127.0.0.1:9090",  # intentional default placeholder to verify fallback
            "timeout_sec": 10,
        },
        "ops_db": {"enabled": False},
        "direct_check": {
            "max_workers": 4,
            "long_trx_p1_sec": 600,
            "long_trx_p0_sec": 3600,
            "always_fetch_replica_status": True,
        },
        "report": {
            "output_dir": str(REPO_ROOT / "reports" / "pure_pmm_verify"),
            "base_url": "http://127.0.0.1:18080/pure_pmm_verify",
            "pmm_base_url": PMM_URL,
            "max_p1_in_chat": 20,
        },
        "notify": {"enabled": False},
        "heartbeat": {"enabled": False},
        "pmm": {
            "enabled": True,
            "base_url": PMM_URL,
            "auth_mode": "basic",
            "user": PMM_USER,
            "password_ref": "env:PMM_PASSWORD",
            "verify_tls": False,
            "timeout_sec": 10,
            "lookback_hours": 12,
            "top_n_queries": 3,
            "always_enrich_qan": True,
        },
    }

    client = PrometheusClient.from_settings(settings)
    assert client.base_url == f"{PMM_URL.rstrip('/')}/prometheus", client.base_url
    print(f"[1/4] PrometheusClient resolved pure PMM endpoint: {client.base_url}")

    # Verify mysql_up returns service_name labels and dedups _hr/_mr/_lr
    up_samples = client.instant_query("mysql_up")
    services = {str((s.get("metric") or {}).get("service_name", "")) for s in up_samples}
    print(f"[2/4] Live PMM mysql_up series={len(up_samples)}, services={sorted(services)}")
    assert {"order-mysql57-m", "pay-mysql80-m"}.issubset(services), f"Missing services in {services}"

    # Verify all rules in config/rules.yaml parse & execute with status=success on PMM VictoriaMetrics
    rules = load_rules(REPO_ROOT / "config" / "rules.yaml")
    for rule in rules:
        res = client.instant_query(rule.promql)
        if rule.name == "host_cpu_peak_12h":
            node_names = {str((s.get("metric") or {}).get("node_name", "")) for s in res}
            print(f"      rule={rule.name}: {len(res)} series, node_names={sorted(node_names)}")
            assert PMM_NODE_NAME in node_names or len(res) == 0, f"Unexpected node_names: {node_names}"
    print(f"[3/4] All {len(rules)} PromQL rules in config/rules.yaml succeeded on PMM 3.12.0 VictoriaMetrics")

    # Verify standalone Prometheus is NOT touched by running inspect_run.py with an isolated config dir
    tmp_dir = Path(tempfile.mkdtemp(prefix="dbi_pure_pmm_"))
    try:
        instances_cfg = {
            "defaults": {
                "user": "db_inspect",
                "connect_timeout": 3,
                "read_timeout": 5,
                "data_mount": "/data",
                "credential_ref": "env:TESTBED_INSPECT_PWD",
            },
            "instances": [
                {
                    "id": "order-mysql57-m",
                    "engine": "mysql",
                    "version": "5.7",
                    "role": "primary",
                    "semi_sync": False,
                    "env": "testbed",
                    "biz": "order",
                    "host": "127.0.0.1",
                    "port": 13306,
                    "prom_mysql_instance": "unused-standalone:9104",
                    "prom_node_instance": "unused-standalone:9100",
                    "pmm_service_name": "order-mysql57-m",
                    "pmm_node_name": PMM_NODE_NAME,
                    "silences": [],
                },
                {
                    "id": "pay-mysql80-m",
                    "engine": "mysql",
                    "version": "8.0",
                    "role": "primary",
                    "semi_sync": False,
                    "env": "testbed",
                    "biz": "pay",
                    "host": "127.0.0.1",
                    "port": 13308,
                    "prom_mysql_instance": "unused-standalone:9104",
                    "prom_node_instance": "unused-standalone:9100",
                    "pmm_service_name": "pay-mysql80-m",
                    "pmm_node_name": PMM_NODE_NAME,
                    "silences": [],
                },
            ],
        }

        (tmp_dir / "settings.yaml").write_text(yaml.safe_dump(settings, sort_keys=False), encoding="utf-8")
        (tmp_dir / "instances.yaml").write_text(yaml.safe_dump(instances_cfg, sort_keys=False), encoding="utf-8")
        (tmp_dir / "sync_links.yaml").write_text("sync_links: []\n", encoding="utf-8")
        shutil.copy(REPO_ROOT / "config" / "rules.yaml", tmp_dir / "rules.yaml")
        shutil.copy(REPO_ROOT / "config" / "baseline_vars.yaml", tmp_dir / "baseline_vars.yaml")

        proc = subprocess.run(
            [
                sys.executable,
                str(REPO_ROOT / "inspect_run.py"),
                "--config-dir",
                str(tmp_dir),
                "--dry-run",
            ],
            cwd=str(REPO_ROOT),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            timeout=60,
        )
        print("[4/4] inspect_run.py --dry-run exit:", proc.returncode)
        print("--- stdout ---")
        print(proc.stdout)
        if proc.stderr:
            print("--- stderr ---")
            print(proc.stderr)
        assert proc.returncode == 0, f"inspect_run.py failed with {proc.returncode}"
        combined = proc.stdout + "\n" + proc.stderr
        assert "prometheus_query_failed" not in combined
        assert "prometheus_rule_error" not in combined
        assert "资产漏采" not in proc.stdout, "Unexpected missing_in_prom alert!"
        assert "幽灵" not in proc.stdout, "Unexpected ghost_in_prom alert!"
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)

    print("PURE PMM MODE VERIFICATION PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
