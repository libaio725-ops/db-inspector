#!/usr/bin/env python3
"""Live Phase 3 heterogeneous testbed orchestrator:
MySQL 5.7 + 8.0 + 8.4 + TiDB v7.5.1 + Oracle 23ai Free + RDS MySQL + Drainer/OGG/DTS.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import oracledb
import pymysql
import requests
import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
TESTBED_CFG = REPO_ROOT / "deploy" / "testbed" / "config"
EVIDENCE_PATH = REPO_ROOT / "reports" / "phase3_live_evidence.json"

INSPECT_PWD = "InspectPass123!"
OPS_PWD = "OpsPass123!"
ORACLE_SYS_PWD = "OraclePass123!"
APP_ORA_PWD = "AppPass123!"


class SyncEmulatorState:
    def __init__(self) -> None:
        self.drainer_lag = 2
        self.drainer_state = "normal"
        self.ogg_status = "RUNNING"
        self.ogg_error = ""
        self.ogg_lag = 1
        self.dts_status = "Synchronizing"
        self.dts_delay = 3
        self.rds_cpu = 42.0
        self.rds_disk = 55.0


def start_sync_and_rds_emulator(state: SyncEmulatorState) -> tuple[ThreadingHTTPServer, int]:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/metrics":
                text = (
                    f'rds_cpu_usage_percent{{instance="rds-emu:9104"}} {state.rds_cpu}\n'
                    f'rds_disk_usage_percent{{instance="rds-emu:9104"}} {state.rds_disk}\n'
                    f'rds_iops_usage_percent{{instance="rds-emu:9104"}} 30\n'
                )
                self._send(200, text.encode("utf-8"), "text/plain; version=0.0.4")
            elif self.path == "/drainer/status":
                self._send_json({"state": state.drainer_state, "checkpoint_lag_sec": state.drainer_lag})
            elif self.path == "/services/v2/replicats/REP_FIN":
                self._send_json(
                    {
                        "response": {
                            "status": state.ogg_status,
                            "lastError": state.ogg_error,
                            "lag": state.ogg_lag,
                        }
                    }
                )
            elif self.path == "/dts/task":
                self._send_json({"status": state.dts_status, "delay_sec": state.dts_delay})
            else:
                self._send(404, b"not found", "text/plain")

        def _send_json(self, obj: dict[str, Any]) -> None:
            self._send(200, json.dumps(obj).encode("utf-8"), "application/json")

        def _send(self, code: int, data: bytes, ctype: str) -> None:
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, format, *args):
            return

    server = ThreadingHTTPServer(("0.0.0.0", 19200), Handler)
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    print("[READY] Sync-link (Drainer/OGG/DTS) + RDS emulator on :19200")
    return server, 19200


def wait_tidb(timeout: int = 90) -> str:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with pymysql.connect(host="127.0.0.1", port=14000, user="root", password="", connect_timeout=3, autocommit=True) as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT VERSION()")
                    ver = str(cur.fetchone()[0])
                    print(f"[READY] TiDB (:14000) -> {ver}")
                    return ver
        except Exception:
            time.sleep(2)
    raise RuntimeError("Timed out waiting for TiDB")


def wait_oracle(timeout: int = 180) -> str:
    deadline = time.monotonic() + timeout
    last_err = ""
    while time.monotonic() < deadline:
        try:
            with oracledb.connect(
                user="system", password=ORACLE_SYS_PWD, host="127.0.0.1", port=11521,
                service_name="FREEPDB1", tcp_connect_timeout=5.0,
            ) as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT VERSION, STATUS FROM V$INSTANCE")
                    ver, status = cur.fetchone()
                    if str(status).upper() == "OPEN":
                        print(f"[READY] Oracle 23ai Free (:11521/FREEPDB1) -> {ver} ({status})")
                        return str(ver)
        except Exception as exc:
            last_err = str(exc)
            time.sleep(3)
    raise RuntimeError(f"Timed out waiting for Oracle 23ai Free: {last_err}")


def init_tidb() -> dict[str, Any]:
    with pymysql.connect(host="127.0.0.1", port=14000, user="root", password="", autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("CREATE DATABASE IF NOT EXISTS test_biz")
            cur.execute(
                "CREATE TABLE IF NOT EXISTS test_biz.tidb_orders (id INT PRIMARY KEY, amt INT)"
            )
            cur.execute("INSERT IGNORE INTO test_biz.tidb_orders VALUES (1, 100), (2, 200)")
            cur.execute(f"CREATE USER IF NOT EXISTS 'db_inspect'@'%' IDENTIFIED BY '{INSPECT_PWD}'")
            cur.execute("GRANT PROCESS, CONFIG ON *.* TO 'db_inspect'@'%'")
            cur.execute("SET GLOBAL tidb_mem_quota_query = 1073741824")
            cur.execute("FLUSH PRIVILEGES")

    # Verify least-privilege on TiDB (cannot SELECT business table)
    with pymysql.connect(host="127.0.0.1", port=14000, user="db_inspect", password=INSPECT_PWD, autocommit=True) as conn:
        with conn.cursor() as cur:
            try:
                cur.execute("SELECT * FROM test_biz.tidb_orders LIMIT 1")
                raise AssertionError("SECURITY FAIL: TiDB db_inspect could SELECT business table!")
            except pymysql.err.OperationalError as exc:
                print(f"[SEC OK] TiDB db_inspect denied SELECT: ERROR {exc.args[0]}: {exc.args[1]}")
                return {"engine": "tidb", "code": exc.args[0], "message": exc.args[1], "passed": True}


def init_oracle() -> dict[str, Any]:
    with oracledb.connect(
        user="system", password=ORACLE_SYS_PWD, host="127.0.0.1", port=11521,
        service_name="FREEPDB1", tcp_connect_timeout=10.0,
    ) as conn:
        conn.autocommit = True
        with conn.cursor() as cur:
            for stmt in [
                f'CREATE USER app_biz IDENTIFIED BY "{APP_ORA_PWD}" QUOTA 20M ON USERS',
                f'CREATE USER db_inspect IDENTIFIED BY "{INSPECT_PWD}"',
            ]:
                try:
                    cur.execute(stmt)
                except oracledb.DatabaseError as exc:
                    if "ORA-01920" not in str(exc):  # user already exists
                        raise
            cur.execute("GRANT CREATE SESSION, CREATE TABLE TO app_biz")
            cur.execute("GRANT CREATE SESSION, SELECT_CATALOG_ROLE TO db_inspect")
            try:
                cur.execute("CREATE TABLE app_biz.ora_orders (id NUMBER PRIMARY KEY, amt NUMBER)")
                cur.execute("INSERT INTO app_biz.ora_orders VALUES (1, 100)")
            except oracledb.DatabaseError as exc:
                if "ORA-00955" not in str(exc):  # table already exists
                    raise
            cur.execute("ALTER SYSTEM SET open_cursors = 300 SCOPE=MEMORY")

    # Verify least-privilege on Oracle 23ai (cannot SELECT business table)
    with oracledb.connect(
        user="db_inspect", password=INSPECT_PWD, host="127.0.0.1", port=11521,
        service_name="FREEPDB1", tcp_connect_timeout=10.0,
    ) as conn:
        with conn.cursor() as cur:
            try:
                cur.execute("SELECT * FROM app_biz.ora_orders")
                raise AssertionError("SECURITY FAIL: Oracle db_inspect could SELECT business table!")
            except oracledb.DatabaseError as exc:
                msg = str(exc)
                print(f"[SEC OK] Oracle 23ai db_inspect denied SELECT: {msg}")
                return {"engine": "oracle", "message": msg, "passed": True}


def write_heterogeneous_config(cfg_dir: Path, emu_port: int) -> None:
    shutil.copytree(TESTBED_CFG, cfg_dir)

    settings = yaml.safe_load((cfg_dir / "settings.yaml").read_text(encoding="utf-8"))
    settings["direct_check"]["long_trx_p1_sec"] = 5
    settings["pmm"] = {"enabled": False}
    (cfg_dir / "settings.yaml").write_text(yaml.safe_dump(settings), encoding="utf-8")

    inst_cfg = yaml.safe_load((cfg_dir / "instances.yaml").read_text(encoding="utf-8"))
    inst_cfg["instances"].extend(
        [
            {
                "id": "tidb-analytics-01",
                "engine": "tidb",
                "version": "7.5.1",
                "role": "primary",
                "env": "testbed",
                "biz": "analytics",
                "host": "127.0.0.1",
                "port": 14000,
                "prom_tidb_instance": "dbi-tidb:10080",
                "prom_node_instance": "node-exporter:9100",
                "credential_ref": "env:TESTBED_INSPECT_PWD",
            },
            {
                "id": "ora-finance-23ai",
                "engine": "oracle",
                "version": "23ai",
                "role": "primary",
                "env": "testbed",
                "biz": "finance",
                "host": "127.0.0.1",
                "port": 11521,
                "service_name": "FREEPDB1",
                "prom_oracle_instance": "dbi-oracle-exp:9161",
                "credential_ref": "env:TESTBED_INSPECT_PWD",
            },
            {
                "id": "rds-shop-01",
                "engine": "rds_mysql",
                "version": "8.0",
                "role": "replica",
                "env": "testbed",
                "biz": "shop",
                "host": "127.0.0.1",
                "port": 13309,
                "prom_instance": "rds-emu:9104",
                "credential_ref": "env:TESTBED_INSPECT_PWD",
            },
        ]
    )
    (cfg_dir / "instances.yaml").write_text(yaml.safe_dump(inst_cfg), encoding="utf-8")

    links_cfg = yaml.safe_load((cfg_dir / "sync_links.yaml").read_text(encoding="utf-8"))
    links_cfg["sync_links"].extend(
        [
            {
                "id": "link-tidb-drainer-01",
                "type": "drainer",
                "source_id": "tidb-analytics-01",
                "target_id": "pay-mysql80-m",
                "max_lag_p1_sec": 30,
                "max_lag_p0_sec": 300,
                "status_url": f"http://127.0.0.1:{emu_port}/drainer/status",
            },
            {
                "id": "link-ora-ogg-fin",
                "type": "ogg",
                "source_id": "ora-finance-23ai",
                "target_id": "pay-mysql80-m",
                "max_lag_p1_sec": 30,
                "max_lag_p0_sec": 300,
                "rest_url": f"http://127.0.0.1:{emu_port}",
                "replicat_name": "REP_FIN",
            },
            {
                "id": "link-rds-dts-01",
                "type": "dts",
                "source_id": "pay-mysql80-m",
                "target_id": "rds-shop-01",
                "max_lag_p1_sec": 30,
                "max_lag_p0_sec": 300,
                "api_url": f"http://127.0.0.1:{emu_port}/dts/task",
            },
        ]
    )
    (cfg_dir / "sync_links.yaml").write_text(yaml.safe_dump(links_cfg), encoding="utf-8")


def run_inspect(cfg_dir: Path, label: str) -> str:
    env = os.environ.copy()
    env["TESTBED_OPS_PWD"] = OPS_PWD
    env["TESTBED_INSPECT_PWD"] = INSPECT_PWD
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
    print(f"\n=== {label} ===")
    print(proc.stdout)
    if proc.returncode != 0:
        print(proc.stderr)
        raise RuntimeError(f"{label} failed with exit code {proc.returncode}")
    return proc.stdout


def main() -> None:
    state = SyncEmulatorState()
    server, emu_port = start_sync_and_rds_emulator(state)
    tmp_dir = Path(tempfile.mkdtemp(prefix="phase3_cfg_"))
    try:
        tidb_ver = wait_tidb()
        ora_ver = wait_oracle()
        tidb_sec = init_tidb()
        ora_sec = init_oracle()

        # Reload Prometheus scrape config wait
        time.sleep(5)
        cfg_dir = tmp_dir / "config"
        write_heterogeneous_config(cfg_dir, emu_port)

        # Run A: Heterogeneous Baseline
        run_a_md = run_inspect(cfg_dir, "Phase 3 Run A (Baseline Multi-Engine)")
        time.sleep(2)

        # Inject faults across TiDB, Oracle 23ai, RDS, Drainer, OGG, DTS
        with pymysql.connect(host="127.0.0.1", port=14000, user="root", password="", autocommit=True) as t_conn:
            with t_conn.cursor() as cur:
                cur.execute("SET GLOBAL tidb_mem_quota_query = 134217728")

        with oracledb.connect(
            user="system", password=ORACLE_SYS_PWD, host="127.0.0.1", port=11521,
            service_name="FREEPDB1", tcp_connect_timeout=10.0,
        ) as o_conn:
            o_conn.autocommit = True
            with o_conn.cursor() as cur:
                cur.execute("ALTER SYSTEM SET open_cursors = 350 SCOPE=MEMORY")

        state.drainer_lag = 48
        state.ogg_status = "ABENDED"
        state.ogg_error = "OGG-01154 / ORA-00001: unique constraint violated"
        state.dts_delay = 380
        state.rds_cpu = 91.5

        # Hold active Oracle 23ai transaction open for >= 6s so V$TRANSACTION catches it
        ora_trx = oracledb.connect(
            user="app_biz", password=APP_ORA_PWD, host="127.0.0.1", port=11521,
            service_name="FREEPDB1", tcp_connect_timeout=10.0,
        )
        try:
            with ora_trx.cursor() as cur:
                cur.execute("UPDATE app_biz.ora_orders SET amt = amt + 50 WHERE id = 1")
            print("[FAULT] Holding Oracle 23ai transaction open for 7s...")
            time.sleep(7)
            run_b_md = run_inspect(cfg_dir, "Phase 3 Run B (Multi-Engine Fault Injection)")
        finally:
            ora_trx.rollback()
            ora_trx.close()

        # Verify all expected engines and sync links fired
        for needle in [
            "异构数据库每日巡检摘要",
            "tidb-analytics-01",
            "tidb_mem_quota_query",
            "ora-finance-23ai",
            "open_cursors",
            "link-tidb-drainer-01",
            "link-ora-ogg-fin",
            "OGG-01154",
            "link-rds-dts-01",
            "380s",
        ]:
            assert needle in run_b_md, f"Missing expected finding '{needle}' in Run B output!"

        report_url = next(
            line.split("：", 1)[1].strip()
            for line in run_b_md.splitlines()
            if line.startswith("- **完整 HTML 报告**：")
        )
        html = requests.get(report_url, timeout=5).content.decode("utf-8")
        assert "engineFilter" in html and "oracle" in html and "tidb" in html
        print(f"[NGINX OK] Heterogeneous HTML report verified at {report_url}")

        evidence = {
            "tidb_version": tidb_ver,
            "oracle_version": ora_ver,
            "security_checks": [tidb_sec, ora_sec],
            "run_a_markdown": run_a_md,
            "run_b_markdown": run_b_md,
            "report_url": report_url,
        }
        EVIDENCE_PATH.write_text(json.dumps(evidence, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"[DONE] Saved Phase 3 live evidence to {EVIDENCE_PATH}")
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)
        server.shutdown()


if __name__ == "__main__":
    main()
