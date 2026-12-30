#!/usr/bin/env python3
"""Live Phase 2 verification against Percona PMM 3.12.0 Server & PMM 3 Client."""

from __future__ import annotations

import os
import shutil
import subprocess
import tempfile
import time
from pathlib import Path

import pymysql
import requests
import urllib3
import yaml

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
TESTBED_CFG = REPO_ROOT / "deploy" / "testbed" / "config"
PMM_URL = "https://127.0.0.1:18443"
PMM_PWD = "AdminPass123!"
ROOT_PWD = "RootPass123!"
INSPECT_PWD = "InspectPass123!"
OPS_PWD = "OpsPass123!"


def main() -> None:
    # 1. Verify PMM 3.12.0 readiness and inventory
    r = requests.get(f"{PMM_URL}/v1/readyz", verify=False, timeout=5)
    assert r.status_code == 200, f"PMM 3 not ready: {r.status_code}"
    inv = requests.get(f"{PMM_URL}/v1/inventory/services", auth=("admin", PMM_PWD), verify=False, timeout=10).json()
    svcs = [s["service_name"] for s in inv.get("mysql", [])]
    print(f"[PMM 3 INV] Registered MySQL services: {svcs}")

    # 2. Generate slow queries on pay-mysql80-m (perfschema) + temporarily set long_query_time=0 on order-mysql57-m
    c80 = pymysql.connect(host="127.0.0.1", port=13308, user="root", password=ROOT_PWD, autocommit=True)
    try:
        with c80.cursor() as cur:
            cur.execute("SET GLOBAL slow_query_log = ON")
            cur.execute("SET SESSION long_query_time = 0.05")
            for _ in range(15):
                cur.execute("SELECT SLEEP(0.06)")
    finally:
        c80.close()

    c57 = pymysql.connect(host="127.0.0.1", port=13306, user="root", password=ROOT_PWD, autocommit=True)
    try:
        with c57.cursor() as cur:
            cur.execute("SET GLOBAL long_query_time = 0.0")
    finally:
        c57.close()

    print("[WAIT] Waiting 8s for Prometheus scrape & PMM 3 ClickHouse ingestion...")
    time.sleep(8)

    # 3. Prepare temporary config dir with a bogus pmm_service_name on billing-mysql84-r1 to prove reconciliation
    tmp_dir = Path(tempfile.mkdtemp(prefix="pmm3_cfg_"))
    try:
        shutil.copytree(TESTBED_CFG, tmp_dir / "config")
        cfg_dir = tmp_dir / "config"

        settings = yaml.safe_load((cfg_dir / "settings.yaml").read_text(encoding="utf-8"))
        settings["pmm"] = {
            "enabled": True,
            "base_url": PMM_URL,
            "auth_mode": "basic",
            "user": "admin",
            "password_ref": "env:TESTBED_PMM_PWD",
            "verify_tls": False,
            "timeout_sec": 10,
            "lookback_hours": 2,
            "top_n_queries": 3,
            "always_enrich_qan": True,
        }
        (cfg_dir / "settings.yaml").write_text(yaml.safe_dump(settings), encoding="utf-8")

        inst_cfg = yaml.safe_load((cfg_dir / "instances.yaml").read_text(encoding="utf-8"))
        for item in inst_cfg["instances"]:
            if item["id"] == "billing-mysql84-r1":
                item["pmm_service_name"] = "unregistered-mysql84"
        (cfg_dir / "instances.yaml").write_text(yaml.safe_dump(inst_cfg), encoding="utf-8")

        env = os.environ.copy()
        env["TESTBED_OPS_PWD"] = OPS_PWD
        env["TESTBED_INSPECT_PWD"] = INSPECT_PWD
        env["TESTBED_PMM_PWD"] = PMM_PWD

        proc = subprocess.run(
            [
                str(REPO_ROOT / ".venv" / "bin" / "python"),
                str(REPO_ROOT / "inspect_run.py"),
                "--config-dir",
                str(cfg_dir),
            ],
            cwd=REPO_ROOT,
            env=env,
            capture_output=True,
            text=True,
        )
        print("=== Phase 2 Live PMM 3.12.0 Inspection Output ===")
        print(proc.stdout)
        if proc.returncode != 0:
            print(proc.stderr)
            raise RuntimeError(f"inspect_run exited {proc.returncode}")

        assert "long_query_time=0" in proc.stdout, "Expected pmm_unsafe_long_query_time P1!"
        assert "unregistered-mysql84" in proc.stdout, "Expected pmm_service_unregistered P1!"

        report_url = next(
            line.split("：", 1)[1].strip()
            for line in proc.stdout.splitlines()
            if line.startswith("- **完整 HTML 报告**：")
        )
        resp = requests.get(report_url, timeout=5)
        html = resp.content.decode("utf-8")
        assert "PMM 3 QAN Top 慢 SQL 指纹" in html, "Expected real QAN Top SQL table in HTML report!"
        print(f"[PMM 3 QAN OK] Verified real ClickHouse Top SQL fingerprints rendered in {report_url}!")
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)
        # Restore safe long_query_time=1.0 on MySQL 5.7
        c57 = pymysql.connect(host="127.0.0.1", port=13306, user="root", password=ROOT_PWD, autocommit=True)
        try:
            with c57.cursor() as cur:
                cur.execute("SET GLOBAL long_query_time = 1.0")
        finally:
            c57.close()


if __name__ == "__main__":
    main()
