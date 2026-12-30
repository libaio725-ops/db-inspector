#!/usr/bin/env python3
"""Automated live testbed orchestrator for MySQL 5.7 + 8.0 + Prometheus + Ops MySQL."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import pymysql
import requests
import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
TESTBED_DIR = REPO_ROOT / "deploy" / "testbed"
CONFIG_DIR = TESTBED_DIR / "config"
SCHEMA_SQL = REPO_ROOT / "sql" / "schema.sql"
EVIDENCE_PATH = REPO_ROOT / "reports" / "live_test_evidence.json"

ROOT_PWD = "RootPass123!"
REPL_PWD = "ReplPass123!"
EXPORTER_PWD = "ExporterPass123!"
INSPECT_PWD = "InspectPass123!"
OPS_PWD = "OpsPass123!"
PROM_URL = "http://127.0.0.1:19090"

MYSQL_PORTS = {
    "mysql57-primary": 13306,
    "mysql57-replica": 13307,
    "mysql80-primary": 13308,
    "mysql80-replica": 13309,
}


def connect_mysql(port: int, user: str = "root", password: str = ROOT_PWD, autocommit: bool = True):
    return pymysql.connect(
        host="127.0.0.1",
        port=port,
        user=user,
        password=password,
        connect_timeout=3,
        read_timeout=15,
        charset="utf8mb4",
        cursorclass=pymysql.cursors.DictCursor,
        autocommit=autocommit,
    )


def wait_for_mysql(name: str, port: int, timeout_sec: int = 120) -> str:
    deadline = time.monotonic() + timeout_sec
    last_err = ""
    while time.monotonic() < deadline:
        try:
            with connect_mysql(port) as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT VERSION() AS v")
                    ver = cur.fetchone()["v"]
                    print(f"[READY] {name} (127.0.0.1:{port}) -> MySQL {ver}")
                    return str(ver)
        except Exception as exc:
            last_err = str(exc)
            time.sleep(2)
    raise RuntimeError(f"Timed out waiting for {name} on port {port}: {last_err}")


def wait_for_prometheus(timeout_sec: int = 60) -> None:
    deadline = time.monotonic() + timeout_sec
    while time.monotonic() < deadline:
        try:
            r = requests.get(f"{PROM_URL}/-/ready", timeout=3)
            if r.status_code == 200:
                print(f"[READY] Prometheus ({PROM_URL})")
                return
        except Exception:
            pass
        time.sleep(2)
    raise RuntimeError("Timed out waiting for Prometheus.")


def exec_statements(port: int, statements: list[str]) -> None:
    with connect_mysql(port) as conn:
        with conn.cursor() as cur:
            for stmt in statements:
                s = stmt.strip()
                if s:
                    cur.execute(s)


def init_mysql57_pair() -> None:
    print("[INIT] Configuring MySQL 5.7 primary (13306) & replica (13307)...")
    exec_statements(
        13306,
        [
            "CREATE DATABASE IF NOT EXISTS test_biz DEFAULT CHARSET=utf8mb4",
            """
            CREATE TABLE IF NOT EXISTS test_biz.orders (
                id INT NOT NULL PRIMARY KEY,
                order_no VARCHAR(64) NOT NULL,
                amount INT NOT NULL DEFAULT 0,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
            ) ENGINE=InnoDB
            """,
            "INSERT IGNORE INTO test_biz.orders (id, order_no, amount) VALUES (1, 'ORD-1001', 120), (2, 'ORD-1002', 240), (3, 'ORD-1003', 360), (4, 'ORD-1004', 480)",
            f"CREATE USER IF NOT EXISTS 'repl'@'%' IDENTIFIED BY '{REPL_PWD}'",
            "GRANT REPLICATION SLAVE ON *.* TO 'repl'@'%'",
            f"CREATE USER IF NOT EXISTS 'exporter'@'%' IDENTIFIED WITH mysql_native_password BY '{EXPORTER_PWD}'",
            "GRANT PROCESS, REPLICATION CLIENT, SELECT ON *.* TO 'exporter'@'%'",
            "REVOKE SELECT ON *.* FROM 'exporter'@'%'",
            "GRANT SELECT ON performance_schema.* TO 'exporter'@'%'",
            f"CREATE USER IF NOT EXISTS 'db_inspect'@'%' IDENTIFIED BY '{INSPECT_PWD}' WITH MAX_USER_CONNECTIONS 3",
            "GRANT PROCESS, REPLICATION CLIENT ON *.* TO 'db_inspect'@'%'",
            "SET GLOBAL innodb_monitor_enable = 'trx_rseg_history_len'",
            "FLUSH PRIVILEGES",
        ],
    )
    exec_statements(
        13307,
        [
            f"CREATE USER IF NOT EXISTS 'exporter'@'%' IDENTIFIED WITH mysql_native_password BY '{EXPORTER_PWD}'",
            "GRANT PROCESS, REPLICATION CLIENT ON *.* TO 'exporter'@'%'",
            "GRANT SELECT ON performance_schema.* TO 'exporter'@'%'",
            f"CREATE USER IF NOT EXISTS 'db_inspect'@'%' IDENTIFIED BY '{INSPECT_PWD}' WITH MAX_USER_CONNECTIONS 3",
            "GRANT PROCESS, REPLICATION CLIENT ON *.* TO 'db_inspect'@'%'",
            "SET GLOBAL innodb_monitor_enable = 'trx_rseg_history_len'",
            "STOP SLAVE",
            f"CHANGE MASTER TO MASTER_HOST='mysql57-primary', MASTER_PORT=3306, MASTER_USER='repl', MASTER_PASSWORD='{REPL_PWD}', MASTER_AUTO_POSITION=1",
            "START SLAVE",
            "FLUSH PRIVILEGES",
            "SET GLOBAL read_only = ON",
            "SET GLOBAL super_read_only = ON",
        ],
    )
    wait_for_replication(13307, "SHOW SLAVE STATUS", "Slave_IO_Running", "Slave_SQL_Running")


def init_mysql80_pair() -> None:
    print("[INIT] Configuring MySQL 8.0 primary (13308), Ops DB & replica (13309)...")
    # Load sql/schema.sql (strip comments & split by ;)
    raw_sql = SCHEMA_SQL.read_text(encoding="utf-8")
    schema_lines = [line for line in raw_sql.splitlines() if not line.strip().startswith("--")]
    schema_stmts = [s.strip() for s in "\n".join(schema_lines).split(";") if s.strip()]

    exec_statements(
        13308,
        [
            "CREATE DATABASE IF NOT EXISTS test_biz DEFAULT CHARSET=utf8mb4",
            """
            CREATE TABLE IF NOT EXISTS test_biz.payments (
                id INT NOT NULL PRIMARY KEY,
                amount INT NOT NULL DEFAULT 0
            ) ENGINE=InnoDB
            """,
            "INSERT IGNORE INTO test_biz.payments (id, amount) VALUES (1, 100), (2, 200)",
            f"CREATE USER IF NOT EXISTS 'repl'@'%' IDENTIFIED BY '{REPL_PWD}'",
            "GRANT REPLICATION SLAVE ON *.* TO 'repl'@'%'",
            f"CREATE USER IF NOT EXISTS 'exporter'@'%' IDENTIFIED WITH mysql_native_password BY '{EXPORTER_PWD}'",
            "GRANT PROCESS, REPLICATION CLIENT ON *.* TO 'exporter'@'%'",
            "GRANT SELECT ON performance_schema.* TO 'exporter'@'%'",
            f"CREATE USER IF NOT EXISTS 'db_inspect'@'%' IDENTIFIED BY '{INSPECT_PWD}' WITH MAX_USER_CONNECTIONS 3",
            "GRANT PROCESS, REPLICATION CLIENT ON *.* TO 'db_inspect'@'%'",
            "SET GLOBAL innodb_monitor_enable = 'trx_rseg_history_len'",
        ]
        + schema_stmts
        + [
            f"CREATE USER IF NOT EXISTS 'db_inspector_ops'@'%' IDENTIFIED BY '{OPS_PWD}'",
            "GRANT ALL PRIVILEGES ON db_inspector.* TO 'db_inspector_ops'@'%'",
            "FLUSH PRIVILEGES",
        ],
    )
    exec_statements(
        13309,
        [
            f"CREATE USER IF NOT EXISTS 'exporter'@'%' IDENTIFIED WITH mysql_native_password BY '{EXPORTER_PWD}'",
            "GRANT PROCESS, REPLICATION CLIENT ON *.* TO 'exporter'@'%'",
            "GRANT SELECT ON performance_schema.* TO 'exporter'@'%'",
            f"CREATE USER IF NOT EXISTS 'db_inspect'@'%' IDENTIFIED BY '{INSPECT_PWD}' WITH MAX_USER_CONNECTIONS 3",
            "GRANT PROCESS, REPLICATION CLIENT ON *.* TO 'db_inspect'@'%'",
            "SET GLOBAL innodb_monitor_enable = 'trx_rseg_history_len'",
            "STOP REPLICA",
            f"CHANGE REPLICATION SOURCE TO SOURCE_HOST='mysql80-primary', SOURCE_PORT=3306, SOURCE_USER='repl', SOURCE_PASSWORD='{REPL_PWD}', SOURCE_AUTO_POSITION=1, GET_SOURCE_PUBLIC_KEY=1",
            "START REPLICA",
            "FLUSH PRIVILEGES",
            "SET GLOBAL read_only = ON",
            "SET GLOBAL super_read_only = ON",
        ],
    )
    wait_for_replication(13309, "SHOW REPLICA STATUS", "Replica_IO_Running", "Replica_SQL_Running")


def wait_for_replication(port: int, sql: str, io_col: str, sql_col: str, timeout_sec: int = 30) -> None:
    deadline = time.monotonic() + timeout_sec
    last_row: dict[str, Any] = {}
    while time.monotonic() < deadline:
        with connect_mysql(port) as conn:
            with conn.cursor() as cur:
                cur.execute(sql)
                row = cur.fetchone() or {}
                last_row = row
                if str(row.get(io_col, "")).upper() == "YES" and str(row.get(sql_col, "")).upper() == "YES":
                    print(f"[REPL OK] port {port}: {io_col}=Yes, {sql_col}=Yes")
                    return
        time.sleep(1)
    raise RuntimeError(f"Replication not healthy on port {port}: {last_row}")


def wait_for_mysql_up_in_prom(timeout_sec: int = 45) -> dict[str, float]:
    expected = {
        "exp-mysql57-m:9104",
        "exp-mysql57-r1:9104",
        "exp-mysql80-m:9104",
        "exp-mysql80-r1:9104",
        "10.99.99.99:9104",
    }
    deadline = time.monotonic() + timeout_sec
    last_seen: dict[str, float] = {}
    while time.monotonic() < deadline:
        resp = requests.get(f"{PROM_URL}/api/v1/query", params={"query": "mysql_up"}, timeout=5).json()
        seen: dict[str, float] = {}
        for s in (resp.get("data") or {}).get("result") or []:
            lbl = s.get("metric", {}).get("instance", "")
            seen[lbl] = float(s["value"][1])
        last_seen = seen
        if expected.issubset(seen.keys()) and all(seen[k] == 1.0 for k in expected):
            print(f"[PROM OK] All mysql_up == 1: {sorted(seen.items())}")
            return seen
        time.sleep(2)
    raise RuntimeError(f"Timed out waiting for mysql_up == 1 in Prometheus: {last_seen}")


def verify_least_privilege() -> list[dict[str, Any]]:
    checks = []
    for label, port, sql in [
        ("mysql57-primary (5.7)", 13306, "SELECT * FROM test_biz.orders LIMIT 1"),
        ("mysql80-primary (8.0)", 13308, "SELECT * FROM test_biz.payments LIMIT 1"),
    ]:
        with connect_mysql(port, user="db_inspect", password=INSPECT_PWD) as conn:
            with conn.cursor() as cur:
                try:
                    cur.execute(sql)
                    raise AssertionError(f"SECURITY FAIL: db_inspect could SELECT on {label}!")
                except pymysql.err.OperationalError as exc:
                    err_code = exc.args[0]
                    assert err_code == 1142, f"Expected 1142, got {exc}"
                    checks.append({"target": label, "sql": sql, "code": err_code, "message": exc.args[1], "passed": True})
                    print(f"[SEC OK] {label}: denied with ERROR {err_code}: {exc.args[1]}")
    return checks


def verify_prod_promql_rules() -> list[dict[str, Any]]:
    rules_cfg = yaml.safe_load((REPO_ROOT / "config" / "rules.yaml").read_text(encoding="utf-8"))
    results = []
    for rule in rules_cfg.get("rules") or []:
        resp = requests.get(f"{PROM_URL}/api/v1/query", params={"query": rule["promql"]}, timeout=10).json()
        status = resp.get("status")
        cnt = len((resp.get("data") or {}).get("result") or [])
        ok = status == "success"
        results.append(
            {
                "name": rule["name"],
                "category": rule["category"],
                "status": status,
                "series_count": cnt,
                "error": resp.get("error", ""),
                "passed": ok,
            }
        )
        print(f"[PROMQL {'OK' if ok else 'FAIL'}] {rule['name']}: status={status}, series={cnt}")
        if not ok:
            raise RuntimeError(f"PromQL rule {rule['name']} failed: {resp}")
    return results


def run_inspector(label: str) -> str:
    env = os.environ.copy()
    env["TESTBED_OPS_PWD"] = OPS_PWD
    env["TESTBED_INSPECT_PWD"] = INSPECT_PWD
    cmd = [
        str(REPO_ROOT / ".venv" / "bin" / "python"),
        str(REPO_ROOT / "inspect_run.py"),
        "--config-dir",
        str(CONFIG_DIR),
    ]
    print(f"\n=== Running {label}: {' '.join(cmd)} ===")
    proc = subprocess.run(cmd, cwd=REPO_ROOT, env=env, capture_output=True, text=True)
    if proc.stderr:
        print(proc.stderr, file=sys.stderr, end="")
    if proc.returncode != 0:
        raise RuntimeError(f"{label} failed with exit code {proc.returncode}")
    print(proc.stdout)
    return proc.stdout


def query_ops_db() -> dict[str, Any]:
    with connect_mysql(13308, user="db_inspector_ops", password=OPS_PWD) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT run_id, started_at, finished_at, total_instances, healthy_count, "
                "p0_count, p1_count, missing_mon_count, status "
                "FROM db_inspector.inspect_runs ORDER BY started_at ASC"
            )
            runs = cur.fetchall()
            cur.execute(
                "SELECT run_id, instance_id, engine, biz, severity, category, rule_name, summary, metric_val, silenced "
                "FROM db_inspector.inspect_findings ORDER BY id ASC"
            )
            findings = cur.fetchall()
            cur.execute(
                "SELECT run_id, instance_id, params_hash, params_json, collected_at "
                "FROM db_inspector.inspect_param_snapshots ORDER BY id ASC"
            )
            snapshots = cur.fetchall()
    return {"runs": runs, "findings": findings, "snapshots": snapshots}


def main() -> None:
    versions: dict[str, str] = {}
    for name, port in MYSQL_PORTS.items():
        versions[name] = wait_for_mysql(name, port)
    wait_for_prometheus()

    init_mysql57_pair()
    init_mysql80_pair()
    mysql_up_map = wait_for_mysql_up_in_prom()

    sec_checks = verify_least_privilege()
    promql_checks = verify_prod_promql_rules()

    # Run #1: Baseline healthy topology
    run1_md = run_inspector("Live Run #1 (Baseline Healthy)")
    time.sleep(2)

    # Inject faults across MySQL 5.7 & MySQL 8.0
    print("\n=== Injecting Real Faults (MySQL 5.7 + MySQL 8.0) ===")
    # Fault A: MySQL 5.7 parameter drift & baseline violation
    exec_statements(13306, ["SET GLOBAL sync_binlog = 0"])
    print("[FAULT A] mysql57-primary: SET GLOBAL sync_binlog = 0")

    # Fault B: MySQL 5.7 real slow query spike (+15 slow queries)
    with connect_mysql(13306) as slow_conn:
        with slow_conn.cursor() as cur:
            cur.execute("SET GLOBAL slow_query_log = ON")
            cur.execute("SET SESSION long_query_time = 0.05")
            for _ in range(15):
                cur.execute("SELECT SLEEP(0.06)")
    print("[FAULT B] mysql57-primary: executed 15 slow queries (slow_query_log=ON, long_query_time=0.05, SLEEP(0.06))")

    # Fault D: MySQL 8.0 replica writable role drift + real errant tx Error 1062 replication break
    exec_statements(
        13309,
        [
            "SET GLOBAL super_read_only = OFF",
            "SET GLOBAL read_only = OFF",
            "INSERT INTO test_biz.payments (id, amount) VALUES (999, 100)",
        ],
    )
    exec_statements(13308, ["INSERT INTO test_biz.payments (id, amount) VALUES (999, 888)"])
    print("[FAULT D] mysql80-replica: super_read_only/read_only OFF + errant tx id=999 -> primary conflict")

    # Fault C: MySQL 5.7 active row-locking long transaction (held open >= 10s during Run #2)
    trx_conn = connect_mysql(13306, autocommit=False)
    try:
        with trx_conn.cursor() as cur:
            cur.execute("BEGIN")
            cur.execute("UPDATE test_biz.orders SET amount = amount + 99 WHERE id < 5")
        print("[FAULT C] mysql57-primary: opened uncommitted UPDATE transaction; waiting 11s for INNODB_TRX & Prometheus scrape...")
        time.sleep(11)

        # Verify Fault D broke replication SQL thread before Run #2
        with connect_mysql(13309) as check_conn:
            with check_conn.cursor() as cur:
                cur.execute("SHOW REPLICA STATUS")
                rs = cur.fetchone() or {}
                print(
                    f"[FAULT D STATUS] Replica_IO_Running={rs.get('Replica_IO_Running')}, "
                    f"Replica_SQL_Running={rs.get('Replica_SQL_Running')}, "
                    f"Last_SQL_Errno={rs.get('Last_SQL_Errno')}, "
                    f"Last_SQL_Error={rs.get('Last_SQL_Error')}"
                )
                repl_error_sample = {
                    "io_running": rs.get("Replica_IO_Running"),
                    "sql_running": rs.get("Replica_SQL_Running"),
                    "errno": rs.get("Last_SQL_Errno"),
                    "last_sql_error": rs.get("Last_SQL_Error"),
                }

        # Run #2: Post-fault inspection (while Fault C transaction is still open)
        run2_md = run_inspector("Live Run #2 (Post-Fault Injection)")
    finally:
        trx_conn.rollback()
        trx_conn.close()
        print("[CLEANUP] Rolled back held MySQL 5.7 long transaction.")

    ops_data = query_ops_db()
    hb_path = REPO_ROOT / "reports" / "testbed_heartbeat.prom"
    heartbeat_text = hb_path.read_text(encoding="utf-8") if hb_path.exists() else ""

    evidence = {
        "versions": versions,
        "mysql_up": mysql_up_map,
        "security_checks": sec_checks,
        "promql_checks": promql_checks,
        "repl_error_sample": repl_error_sample,
        "run1_markdown": run1_md,
        "run2_markdown": run2_md,
        "ops_db": ops_data,
        "heartbeat_prom": heartbeat_text,
    }
    EVIDENCE_PATH.parent.mkdir(parents=True, exist_ok=True)
    EVIDENCE_PATH.write_text(json.dumps(evidence, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    print(f"\n[DONE] Wrote live test evidence to {EVIDENCE_PATH}")
    print("\n=== db_inspector.inspect_runs ===")
    for row in ops_data["runs"]:
        print(row)
    print("\n=== reports/testbed_heartbeat.prom ===")
    print(heartbeat_text)


if __name__ == "__main__":
    main()
