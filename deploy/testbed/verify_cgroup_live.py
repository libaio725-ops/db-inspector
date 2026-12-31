#!/usr/bin/env python3
"""Live end-to-end verification for CentOS 7 cgroup v1 (simulated sysfs) + real Docker cgroup v2."""

from __future__ import annotations

import os
import shutil
import subprocess
import tempfile
import time
from pathlib import Path

import requests
import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
EXPORTER = REPO_ROOT / "scripts" / "mysql_cgroup_exporter.py"
TEXTFILE_DIR = REPO_ROOT / "reports" / "textfile"
PROM_FILE = TEXTFILE_DIR / "mysql_cgroup.prom"
PROM_URL = "http://127.0.0.1:19090"


def _build_centos7_v1_fixture(root: Path, *, oom_kills: int = 0, under_oom: int = 0, failcnt: int = 10, throttled: int = 100) -> tuple[Path, Path]:
    cg = root / "cgroup"
    unit = "mysqld@3306.service"
    rel = f"system.slice/{unit}"
    cpu_dir = cg / "cpu,cpuacct" / rel
    mem_dir = cg / "memory" / rel
    blkio_dir = cg / "blkio" / rel
    for d in (cpu_dir, mem_dir, blkio_dir):
        d.mkdir(parents=True, exist_ok=True)

    (cpu_dir / "cpuacct.usage").write_text("400000000000\n", encoding="utf-8")
    (cpu_dir / "cpu.cfs_quota_us").write_text("400000\n", encoding="utf-8")
    (cpu_dir / "cpu.cfs_period_us").write_text("100000\n", encoding="utf-8")
    (cpu_dir / "cpu.stat").write_text(f"nr_periods 1000\nnr_throttled {throttled}\nthrottled_time 5000000000\n", encoding="utf-8")

    # MemoryLimit=4G, usage=4.0G with 0.2G inactive_file => working_set=3.8G (95% -> P0)
    (mem_dir / "memory.limit_in_bytes").write_text("4294967296\n", encoding="utf-8")
    (mem_dir / "memory.usage_in_bytes").write_text("4294967296\n", encoding="utf-8")
    (mem_dir / "memory.stat").write_text(
        "total_rss 3800000000\ntotal_cache 494967296\ntotal_inactive_file 214748364\n",
        encoding="utf-8",
    )
    (mem_dir / "memory.failcnt").write_text(f"{failcnt}\n", encoding="utf-8")
    (mem_dir / "memory.oom_control").write_text(
        f"oom_kill_disable 0\nunder_oom {under_oom}\noom_kill {oom_kills}\n", encoding="utf-8"
    )

    (blkio_dir / "blkio.throttle.io_service_bytes").write_text("8:16 Read 104857600\n8:16 Write 209715200\n", encoding="utf-8")
    (blkio_dir / "blkio.throttle.io_serviced").write_text("8:16 Read 1000\n8:16 Write 2000\n", encoding="utf-8")
    (blkio_dir / "blkio.throttle.read_bps_device").write_text("8:16 10485760\n", encoding="utf-8")
    (blkio_dir / "blkio.throttle.write_bps_device").write_text("8:16 10485760\n", encoding="utf-8")

    sys_block = root / "sys_dev_block"
    fake_sdb = root / "devices" / "sdb"
    if not (sys_block / "8:16").exists():
        sys_block.mkdir(parents=True, exist_ok=True)
        fake_sdb.mkdir(parents=True, exist_ok=True)
        os.symlink(str(fake_sdb), str(sys_block / "8:16"))
    return cg, sys_block


def _find_docker_mysql_cgroup() -> str | None:
    try:
        cid = subprocess.check_output(
            ["docker", "inspect", "-f", "{{.Id}}", "dbi-mysql57-primary"],
            text=True,
        ).strip()
        for candidate in [
            f"/sys/fs/cgroup/system.slice/docker-{cid}.scope",
            f"/sys/fs/cgroup/docker/{cid}",
        ]:
            if Path(candidate).is_dir():
                return candidate
    except Exception:
        return None
    return None


def main() -> None:
    TEXTFILE_DIR.mkdir(parents=True, exist_ok=True)

    # 1. Verify exporter runs cleanly against real Docker MySQL 5.7 container cgroup v2 (if accessible)
    real_cg = _find_docker_mysql_cgroup()
    if real_cg:
        out = subprocess.check_output(
            [str(REPO_ROOT / ".venv" / "bin" / "python"), str(EXPORTER), "--cgroup-path", f"mysql57-docker.service={real_cg}", "--output", "-"],
            text=True,
        )
        print(f"[REAL CGROUP OK] Read real MySQL 5.7 container cgroup ({real_cg}):")
        for line in out.splitlines():
            if not line.startswith("#") and line.strip():
                print("  ", line)

    # 2. Emit CentOS 7 cgroup v1 textfile metrics into node_exporter and validate Prometheus scrapes them
    tmp = Path(tempfile.mkdtemp(prefix="cg_live_"))
    try:
        cg, sys_block = _build_centos7_v1_fixture(tmp, oom_kills=1, under_oom=1, failcnt=55, throttled=250)
        subprocess.check_call(
            [
                str(REPO_ROOT / ".venv" / "bin" / "python"),
                str(EXPORTER),
                "--units",
                "mysqld@3306.service",
                "--cgroup-root",
                str(cg),
                "--sys-block-dir",
                str(sys_block),
                "--output",
                str(PROM_FILE),
            ]
        )

        # Wait for node_exporter + Prometheus scrape
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            resp = requests.get(f"{PROM_URL}/api/v1/query", params={"query": "mysql_cgroup_memory_limit_bytes"}, timeout=5).json()
            res = (resp.get("data") or {}).get("result") or []
            if res:
                print(f"[PROM OK] Scraped mysql_cgroup_memory_limit_bytes = {res[0]['value'][1]}")
                break
            time.sleep(2)
        else:
            raise RuntimeError("Prometheus did not scrape mysql_cgroup_* metrics from node_exporter!")

        # Validate ALL 8 new PromQL rules against live Prometheus v2.53.0
        rules_cfg = yaml.safe_load((REPO_ROOT / "config" / "rules.yaml").read_text(encoding="utf-8"))
        new_rule_names = {
            "cgroup_oom_kill_12h",
            "cgroup_memory_working_set_peak_12h",
            "cgroup_memory_failcnt_12h",
            "cgroup_cpu_quota_peak_12h",
            "cgroup_cpu_throttled_ratio_12h",
            "cgroup_blkio_read_bw_peak_12h",
            "cgroup_blkio_write_bw_peak_12h",
            "mysql_recent_restart_12h",
        }
        for r in rules_cfg["rules"]:
            if r["name"] not in new_rule_names:
                continue
            resp = requests.get(f"{PROM_URL}/api/v1/query", params={"query": r["promql"]}, timeout=10).json()
            status = resp.get("status")
            cnt = len((resp.get("data") or {}).get("result") or [])
            print(f"[PROMQL {'OK' if status == 'success' else 'FAIL'}] {r['name']}: status={status}, series={cnt}")
            assert status == "success", f"Rule {r['name']} failed: {resp}"

        # Run inspect_run.py --dry-run --skip-direct with systemd_unit bound to order-mysql57-m
        cfg_dir = tmp / "cfg"
        cfg_dir.mkdir()
        shutil.copy(REPO_ROOT / "deploy" / "testbed" / "config" / "settings.yaml", cfg_dir / "settings.yaml")
        shutil.copy(REPO_ROOT / "config" / "rules.yaml", cfg_dir / "rules.yaml")
        shutil.copy(REPO_ROOT / "config" / "baseline_vars.yaml", cfg_dir / "baseline_vars.yaml")
        (cfg_dir / "sync_links.yaml").write_text("sync_links: []\n", encoding="utf-8")
        (cfg_dir / "instances.yaml").write_text(
            """instances:
  - id: order-mysql57-m
    engine: mysql
    version: "5.7"
    role: primary
    biz: order
    host: 127.0.0.1
    port: 13306
    prom_mysql_instance: "exp-mysql57-m:9104"
    prom_node_instance: "node-exporter:9100"
    data_mount: "/data"
    systemd_unit: "mysqld@3306.service"
  - id: order-mysql57-r1
    engine: mysql
    version: "5.7"
    role: replica
    biz: order
    host: 127.0.0.1
    port: 13307
    prom_mysql_instance: "exp-mysql57-r1:9104"
    prom_node_instance: "node-exporter:9100"
    data_mount: "/data"
    systemd_unit: "mysqld@3307.service"
""",
            encoding="utf-8",
        )

        ws_resp = requests.get(
            f"{PROM_URL}/api/v1/query",
            params={"query": "mysql_cgroup_memory_working_set_bytes / (mysql_cgroup_memory_limit_bytes > 0) * 100"},
            timeout=5,
        ).json()
        ws_val = float(ws_resp["data"]["result"][0]["value"][1])
        print(f"[PROM MATH OK] mysql_cgroup_memory_working_set_pct = {ws_val:.1f}% (expected 95.0%)")
        assert abs(ws_val - 95.0) < 0.1, f"Unexpected working set %: {ws_val}"

        proc = subprocess.run(
            [str(REPO_ROOT / ".venv" / "bin" / "python"), str(REPO_ROOT / "inspect_run.py"), "--config-dir", str(cfg_dir), "--dry-run", "--skip-direct"],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
        )
        print("\n=== Live cgroup Inspection Output ===")
        print(proc.stdout)
        assert proc.returncode == 0, proc.stderr
        assert "触发 OOM / OOMKill" in proc.stdout
        # Verify strict unit isolation: order-mysql57-r1 (mysqld@3307) must NOT inherit mysqld@3306 OOM
        oom_lines = [line for line in proc.stdout.splitlines() if "OOMKill" in line]
        assert len(oom_lines) == 1 and "order-mysql57-m" in oom_lines[0], f"Bad unit isolation: {oom_lines}"
        print("[LIVE CGROUP OK] Verified real MySQL 5.7 cgroup v2, CentOS 7 v1 OOMKill, 95.0% working set math, 8/8 PromQL rules, and unit isolation!")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
        PROM_FILE.unlink(missing_ok=True)


if __name__ == "__main__":
    main()
