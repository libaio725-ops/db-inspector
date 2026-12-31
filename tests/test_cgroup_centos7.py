"""Unit tests for CentOS 7 systemd cgroup v1/v2 exporter, unit isolation, and OOM correlation."""

from __future__ import annotations

import os
from datetime import datetime
from pathlib import Path

from collectors.prom_mysql import PromMySQLCollector, PrometheusClient
from core.evaluator import evaluate_inspection
from core.models import Finding, InspectContext, Instance, PromRule
from core.store import MemoryOpsStore
from scripts.mysql_cgroup_exporter import collect_metrics, format_prometheus_text


def _samples_to_map(samples) -> dict[tuple[str, tuple[tuple[str, str], ...]], float]:
    return {(name, tuple(sorted(labels.items()))): val for name, labels, val in samples}


def _make_sys_block(tmp_path: Path) -> Path:
    sys_block = tmp_path / "sys_dev_block"
    sys_block.mkdir(parents=True)
    fake_sdb = tmp_path / "devices" / "sdb"
    fake_sdb.mkdir(parents=True)
    os.symlink(str(fake_sdb), str(sys_block / "8:16"))
    return sys_block


def test_centos7_cgroup_v1_exact_systemd_limits_and_oom_control(tmp_path: Path):
    cg_root = tmp_path / "cgroup"
    unit = "mysqld@3306.service"
    rel = f"system.slice/{unit}"
    cpu_dir = cg_root / "cpu,cpuacct" / rel
    mem_dir = cg_root / "memory" / rel
    blkio_dir = cg_root / "blkio" / rel
    for d in (cpu_dir, mem_dir, blkio_dir):
        d.mkdir(parents=True)

    # CPUQuota=400%
    (cpu_dir / "cpuacct.usage").write_text("123456789000\n", encoding="utf-8")
    (cpu_dir / "cpu.cfs_quota_us").write_text("400000\n", encoding="utf-8")
    (cpu_dir / "cpu.cfs_period_us").write_text("100000\n", encoding="utf-8")
    (cpu_dir / "cpu.stat").write_text(
        "nr_periods 1000\nnr_throttled 150\nthrottled_time 2500000000\n", encoding="utf-8"
    )

    # MemoryLimit=4G (4294967296 bytes), usage=3.8G with 1.0G inactive_file => working_set=2.8G
    (mem_dir / "memory.limit_in_bytes").write_text("4294967296\n", encoding="utf-8")
    (mem_dir / "memory.usage_in_bytes").write_text(str(int(3.8 * 1024**3)) + "\n", encoding="utf-8")
    (mem_dir / "memory.stat").write_text(
        f"total_rss {int(2.6 * 1024**3)}\n"
        f"total_cache {int(1.2 * 1024**3)}\n"
        f"total_inactive_file {int(1.0 * 1024**3)}\n",
        encoding="utf-8",
    )
    (mem_dir / "memory.failcnt").write_text("42\n", encoding="utf-8")
    (mem_dir / "memory.oom_control").write_text("oom_kill_disable 0\nunder_oom 0\noom_kill 2\n", encoding="utf-8")

    # BlockIOReadBandwidth=/dev/sdb 10M, BlockIOWriteBandwidth=/dev/sdb 10M
    (blkio_dir / "blkio.throttle.io_service_bytes").write_text(
        "8:16 Read 104857600\n8:16 Write 52428800\nTotal 157286400\n", encoding="utf-8"
    )
    (blkio_dir / "blkio.throttle.io_serviced").write_text(
        "8:16 Read 4000\n8:16 Write 2000\n", encoding="utf-8"
    )
    (blkio_dir / "blkio.throttle.read_bps_device").write_text("8:16 10485760\n", encoding="utf-8")
    (blkio_dir / "blkio.throttle.write_bps_device").write_text("8:16 10485760\n", encoding="utf-8")

    sys_block = _make_sys_block(tmp_path)
    samples = collect_metrics(
        cgroup_root=str(cg_root),
        sys_block_dir=str(sys_block),
        unit_glob="mysqld*.service",
    )
    m = _samples_to_map(samples)
    ul = (("unit", unit),)
    dl = (("device", "sdb"), ("unit", unit))

    assert m[("mysql_cgroup_cpu_quota_cores", ul)] == 4.0
    assert m[("mysql_cgroup_cpu_throttled_periods_total", ul)] == 150.0
    assert m[("mysql_cgroup_memory_limit_bytes", ul)] == 4294967296.0
    assert m[("mysql_cgroup_memory_working_set_bytes", ul)] == float(int(3.8 * 1024**3) - int(1.0 * 1024**3))
    assert m[("mysql_cgroup_memory_failcnt_total", ul)] == 42.0
    assert m[("mysql_cgroup_oom_kills_total", ul)] == 2.0
    assert m[("mysql_cgroup_blkio_read_bytes_total", dl)] == 104857600.0
    assert m[("mysql_cgroup_blkio_write_bytes_total", dl)] == 52428800.0
    assert m[("mysql_cgroup_blkio_read_bps_limit_bytes", dl)] == 10485760.0
    assert m[("mysql_cgroup_blkio_write_bps_limit_bytes", dl)] == 10485760.0

    prom_text = format_prometheus_text(samples, now_ts=1798640000)
    assert 'mysql_cgroup_cpu_quota_cores{unit="mysqld@3306.service"} 4' in prom_text
    assert 'mysql_cgroup_blkio_write_bps_limit_bytes{device="sdb",unit="mysqld@3306.service"} 10485760' in prom_text


def test_centos7_oom_fallback_from_kernel_log(tmp_path: Path):
    cg_root = tmp_path / "cgroup"
    unit = "mysqld.service"
    mem_dir = cg_root / "memory" / "system.slice" / unit
    mem_dir.mkdir(parents=True)
    # Older CentOS 7 3.10 kernel without oom_kill field
    (mem_dir / "memory.oom_control").write_text("oom_kill_disable 0\nunder_oom 0\n", encoding="utf-8")
    dmesg = tmp_path / "dmesg.log"
    dmesg.write_text(
        "Dec 30 10:00:01 host kernel: Memory cgroup out of memory: Kill process 12345 (mysqld) score 800 or sacrifice child\n"
        "Dec 30 10:05:01 host kernel: Out of memory: Kill process 2222 (python3) score 100 or sacrifice child\n",
        encoding="utf-8",
    )

    samples = collect_metrics(
        units=[unit],
        cgroup_root=str(cg_root),
        dmesg_file=str(dmesg),
    )
    m = _samples_to_map(samples)
    assert m[("mysql_cgroup_oom_kills_total", (("unit", unit),))] == 1.0


def test_cgroup_v2_parsing(tmp_path: Path):
    cg_root = tmp_path / "cg2"
    unit = "mysqld.service"
    unit_dir = cg_root / "system.slice" / unit
    unit_dir.mkdir(parents=True)
    (cg_root / "cgroup.controllers").write_text("cpu memory io\n", encoding="utf-8")
    (unit_dir / "cpu.stat").write_text("usage_usec 5000000\nnr_periods 200\nnr_throttled 25\nthrottled_usec 300000\n", encoding="utf-8")
    (unit_dir / "cpu.max").write_text("400000 100000\n", encoding="utf-8")
    (unit_dir / "memory.current").write_text("3221225472\n", encoding="utf-8")
    (unit_dir / "memory.max").write_text("4294967296\n", encoding="utf-8")
    (unit_dir / "memory.stat").write_text("anon 2147483648\nfile 1073741824\ninactive_file 536870912\n", encoding="utf-8")
    (unit_dir / "memory.events").write_text("high 12\noom 1\noom_kill 1\n", encoding="utf-8")
    (unit_dir / "io.stat").write_text("8:16 rbytes=2048 wbytes=4096 rios=10 wios=20\n", encoding="utf-8")
    (unit_dir / "io.max").write_text("8:16 rbps=10485760 wbps=10485760\n", encoding="utf-8")

    sys_block = _make_sys_block(tmp_path)
    samples = collect_metrics(cgroup_root=str(cg_root), sys_block_dir=str(sys_block), cgroup_version=2)
    m = _samples_to_map(samples)
    ul = (("unit", unit),)
    dl = (("device", "sdb"), ("unit", unit))
    assert m[("mysql_cgroup_cpu_quota_cores", ul)] == 4.0
    assert m[("mysql_cgroup_memory_working_set_bytes", ul)] == float(3221225472 - 536870912)
    assert m[("mysql_cgroup_memory_failcnt_total", ul)] == 12.0
    assert m[("mysql_cgroup_oom_kills_total", ul)] == 1.0
    assert m[("mysql_cgroup_blkio_read_bps_limit_bytes", dl)] == 10485760.0


def test_prom_collector_unit_isolation_and_oom_restart_correlation():
    class FakeProm(PrometheusClient):
        def instant_query(self, promql: str):
            if promql == "mysql_up":
                return [
                    {"metric": {"instance": "10.0.0.1:9104"}, "value": [0, "1"]},
                    {"metric": {"instance": "10.0.0.1:9105"}, "value": [0, "1"]},
                ]
            if "oom_kills" in promql:
                return [
                    {"metric": {"instance": "10.0.0.1:9100", "unit": "mysqld@3306.service"}, "value": [0, "1"]}
                ]
            if "mysql_global_status_uptime" in promql:
                return [{"metric": {"instance": "10.0.0.1:9104"}, "value": [0, "300"]}]
            return []

    i3306 = Instance(
        id="db-3306", engine="mysql", version="5.7", role="primary", semi_sync=False,
        env="prod", biz="order", host="10.0.0.1", port=3306,
        prom_mysql_instance="10.0.0.1:9104", prom_node_instance="10.0.0.1:9100",
        systemd_unit="mysqld@3306.service",
    )
    i3307 = Instance(
        id="db-3307", engine="mysql", version="5.7", role="replica", semi_sync=False,
        env="prod", biz="order", host="10.0.0.1", port=3307,
        prom_mysql_instance="10.0.0.1:9105", prom_node_instance="10.0.0.1:9100",
        systemd_unit="mysqld@3307.service",
    )
    rules = [
        PromRule(
            name="cgroup_oom_kill_12h", category="cgroup", title="OOM", target="node",
            match_unit=True, promql="oom_kills", mode="boolean_match", severity="P0",
            summary_template="MySQL cgroup `{systemd_unit}` 触发 OOM / OOMKill",
        ),
        PromRule(
            name="mysql_recent_restart_12h", category="alive", title="restart", target="mysql",
            promql="mysql_global_status_uptime", op="<", p1=43200,
            summary_template="uptime {value:.0f}s",
        ),
    ]
    ctx = InspectContext("r-oom", datetime.now(), [i3306, i3307], [i3306, i3307], [], rules, {}, {})
    ctx.raw_findings = PromMySQLCollector(client=FakeProm("http://fake:9090")).collect(ctx)

    report = evaluate_inspection(ctx, MemoryOpsStore())
    oom_findings = [f for f in report.findings if f.rule_name == "cgroup_oom_kill_12h"]
    # Isolated to db-3306 only, NOT db-3307
    assert len(oom_findings) == 1
    assert oom_findings[0].instance_id == "db-3306"
    assert oom_findings[0].severity == "P0"
    assert oom_findings[0].details.get("correlated_restart") is True
    assert "高度确认为 OOMKill 导致" in oom_findings[0].summary
