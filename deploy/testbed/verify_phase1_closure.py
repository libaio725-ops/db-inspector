#!/usr/bin/env python3
"""Live Phase 1 closure verification: MySQL 8.4, Nginx HTTP 200, Webhook, consecutive runs, weekly-autoinc."""

from __future__ import annotations

import json
import os
import subprocess
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pymysql
import requests
import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
TESTBED_CFG = REPO_ROOT / "deploy" / "testbed" / "config"
ROOT_PWD = "RootPass123!"
EXPORTER_PWD = "ExporterPass123!"
INSPECT_PWD = "InspectPass123!"
OPS_PWD = "OpsPass123!"


def connect(port: int, user: str = "root", password: str = ROOT_PWD):
    return pymysql.connect(
        host="127.0.0.1",
        port=port,
        user=user,
        password=password,
        connect_timeout=3,
        read_timeout=15,
        cursorclass=pymysql.cursors.DictCursor,
        autocommit=True,
    )


def wait_mysql(port: int, label: str, timeout: int = 120) -> str:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with connect(port) as c:
                with c.cursor() as cur:
                    cur.execute("SELECT VERSION() AS v")
                    ver = cur.fetchone()["v"]
                    print(f"[READY] {label} (:{port}) -> MySQL {ver}")
                    return str(ver)
        except Exception:
            time.sleep(2)
    raise RuntimeError(f"Timed out waiting for {label} on :{port}")


def init_mysql84_and_autoinc() -> None:
    wait_mysql(13310, "mysql84-replica")
    with connect(13310) as c:
        with c.cursor() as cur:
            for stmt in [
                f"CREATE USER IF NOT EXISTS 'exporter'@'%' IDENTIFIED WITH mysql_native_password BY '{EXPORTER_PWD}'",
                "GRANT PROCESS, REPLICATION CLIENT ON *.* TO 'exporter'@'%'",
                "GRANT SELECT ON performance_schema.* TO 'exporter'@'%'",
                f"CREATE USER IF NOT EXISTS 'db_inspect'@'%' IDENTIFIED BY '{INSPECT_PWD}' WITH MAX_USER_CONNECTIONS 3",
                "GRANT PROCESS, REPLICATION CLIENT ON *.* TO 'db_inspect'@'%'",
                "SET GLOBAL read_only = ON",
                "SET GLOBAL super_read_only = ON",
                "FLUSH PRIVILEGES",
            ]:
                cur.execute(stmt)
    # Seed high auto-increment INT table on MySQL 5.7 replica (13307) for weekly-autoinc test
    with connect(13306) as c:
        with c.cursor() as cur:
            cur.execute("CREATE DATABASE IF NOT EXISTS test_biz")
            cur.execute(
                "CREATE TABLE IF NOT EXISTS test_biz.autoinc_hot ("
                "  id INT NOT NULL AUTO_INCREMENT PRIMARY KEY,"
                "  payload VARCHAR(32)"
                ") ENGINE=InnoDB AUTO_INCREMENT=1900000000"
            )
            cur.execute("INSERT IGNORE INTO test_biz.autoinc_hot (payload) VALUES ('x')")
    # Grant metadata SELECT ONLY on 5.7 replica? Wait: weekly-autoinc reads information_schema.TABLES/COLUMNS
    # which in MySQL only shows tables visible to the user (PROCESS/REPLICATION CLIENT can't see test_biz unless SELECT granted).
    # Create dedicated minimal SELECT user on replica or test with root? Wait: test with db_inspect having SELECT on test_biz only on replica!
    with connect(13307) as c:
        with c.cursor() as cur:
            cur.execute("SET GLOBAL super_read_only = OFF")
            cur.execute("GRANT SELECT ON test_biz.* TO 'db_inspect'@'%'")
            cur.execute("SET GLOBAL super_read_only = ON")
            cur.execute("FLUSH PRIVILEGES")
    # Wait for MySQL 8.4 exporter in Prometheus
    deadline = time.monotonic() + 40
    while time.monotonic() < deadline:
        r = requests.get("http://127.0.0.1:19090/api/v1/query", params={"query": "mysql_up"}, timeout=5).json()
        vals = {s["metric"]["instance"]: float(s["value"][1]) for s in r.get("data", {}).get("result", [])}
        if vals.get("exp-mysql84:9104") == 1.0:
            print("[PROM OK] exp-mysql84:9104 mysql_up == 1")
            break
        time.sleep(2)
    else:
        raise RuntimeError("exp-mysql84:9104 did not reach mysql_up == 1")

    # Wait for table to replicate to 5.7 replica
    time.sleep(2)


def run_with_webhook() -> tuple[str, list[dict]]:
    received: list[dict] = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(length).decode("utf-8"))
            received.append({"path": self.path, "body": body})
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b'{"errcode":0,"errmsg":"ok"}')

        def log_message(self, format, *args):
            return

    server = HTTPServer(("127.0.0.1", 0), Handler)
    port = server.server_address[1]
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    try:
        base_settings = yaml.safe_load((TESTBED_CFG / "settings.yaml").read_text(encoding="utf-8"))
        base_settings["notify"] = {
            "enabled": True,
            "provider": "wecom",
            "webhook_url_ref": f"http://127.0.0.1:{port}/webhook",
            "timeout_sec": 5,
        }
        with tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False, encoding="utf-8") as tf:
            yaml.safe_dump(base_settings, tf)
            tmp_settings = Path(tf.name)

        env = os.environ.copy()
        env["TESTBED_OPS_PWD"] = OPS_PWD
        env["TESTBED_INSPECT_PWD"] = INSPECT_PWD

        try:
            proc = subprocess.run(
                [
                    str(REPO_ROOT / ".venv" / "bin" / "python"),
                    str(REPO_ROOT / "inspect_run.py"),
                    "--config-dir",
                    str(TESTBED_CFG),
                    "--settings",
                    str(tmp_settings),
                ],
                cwd=REPO_ROOT,
                env=env,
                capture_output=True,
                text=True,
            )
            if proc.returncode != 0:
                raise RuntimeError(f"inspect_run failed:\n{proc.stderr}\n{proc.stdout}")
            return proc.stdout, received
        finally:
            tmp_settings.unlink(missing_ok=True)
    finally:
        server.shutdown()


def run_weekly_autoinc() -> str:
    env = os.environ.copy()
    env["TESTBED_OPS_PWD"] = OPS_PWD
    env["TESTBED_INSPECT_PWD"] = INSPECT_PWD
    proc = subprocess.run(
        [
            str(REPO_ROOT / ".venv" / "bin" / "python"),
            str(REPO_ROOT / "inspect_run.py"),
            "--config-dir",
            str(TESTBED_CFG),
            "--mode",
            "weekly-autoinc",
            "--dry-run",
        ],
        cwd=REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"weekly-autoinc failed:\n{proc.stderr}\n{proc.stdout}")
    return proc.stdout


def main() -> None:
    init_mysql84_and_autoinc()

    # Check MySQL 8.4 direct check + consecutive counts + Nginx + Webhook
    md, webhooks = run_with_webhook()
    print("=== Phase 1 Closure Daily Run (5.7 + 8.0 + 8.4 + Webhook + Nginx) ===")
    print(md)
    assert "连续" in md and "次未恢复" in md, "Expected consecutive recurrence tag in Markdown!"
    assert "billing-mysql84-r1" in md, "Expected MySQL 8.4 instance inspected!"
    assert len(webhooks) == 1, f"Expected 1 webhook POST, got {len(webhooks)}"
    assert webhooks[0]["body"]["msgtype"] == "markdown"
    print(f"[WEBHOOK OK] Captured WeCom markdown payload ({len(webhooks[0]['body']['markdown']['content'])} chars)")

    # Verify Nginx serves the generated HTML report
    report_url = next(
        line.split("：", 1)[1].strip()
        for line in md.splitlines()
        if line.startswith("- **完整 HTML 报告**：")
    )
    resp = requests.get(report_url, timeout=5)
    assert resp.status_code == 200 and "MySQL" in resp.text, f"Nginx check failed: {resp.status_code}"
    print(f"[NGINX OK] GET {report_url} -> HTTP {resp.status_code} ({len(resp.text)} bytes)")

    # Verify weekly-autoinc catches 5.7 replica INT table (~88.5% -> P0)
    autoinc_md = run_weekly_autoinc()
    print("\n=== Phase 1 Closure Weekly Auto-Increment Run ===")
    print(autoinc_md)
    assert "autoinc_hot" in autoinc_md and "P0" in autoinc_md, "Expected P0 autoinc_hot finding!"
    print("[AUTOINC OK] Detected test_biz.autoinc_hot near INT overflow on MySQL 5.7 replica!")


if __name__ == "__main__":
    main()
