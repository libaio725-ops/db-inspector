#!/usr/bin/env python3
"""Zero-dependency MySQL systemd cgroup v1 (CentOS 7) / v2 metrics exporter.

Compatible with CentOS 7 Python 3.6+ (standard library only, no PEP 563/585 syntax).
Exports CPU, Memory (working set + failcnt + OOM), and BlockIO metrics for either:
- node_exporter --collector.textfile.directory (default .prom atomic write), or
- PMM external exporter / Prometheus scrape via optional --listen-addr HTTP /metrics.
"""

import argparse
import fnmatch
from http.server import BaseHTTPRequestHandler, HTTPServer
import os
import re
import subprocess
import sys
import time
from typing import Dict, List, Optional, Tuple

_UNLIMITED_MEM_THRESHOLD = 1 << 60
_OOM_LINE_RE = re.compile(
    r"(?:Memory cgroup out of memory|Out of memory):\s*Kill process\s+\d+\s+\(([^)]+)\)",
    re.IGNORECASE,
)


def _read_text(path: str) -> Optional[str]:
    try:
        with open(path, "r", encoding="utf-8", errors="ignore") as fh:
            return fh.read().strip()
    except OSError:
        return None


def _read_int(path: str) -> Optional[int]:
    raw = _read_text(path)
    if raw is None or raw == "" or raw == "max":
        return None
    try:
        return int(raw.split()[0])
    except ValueError:
        return None


def _read_kv_ints(path: str) -> Dict[str, int]:
    result = {}  # type: Dict[str, int]
    raw = _read_text(path)
    if not raw:
        return result
    for line in raw.splitlines():
        parts = line.strip().split()
        if len(parts) >= 2:
            try:
                result[parts[0]] = int(parts[1])
            except ValueError:
                continue
    return result


def _escape_label(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def _detect_cgroup_version(cgroup_root: str) -> int:
    if (
        os.path.isdir(os.path.join(cgroup_root, "memory"))
        or os.path.isdir(os.path.join(cgroup_root, "cpu,cpuacct"))
        or os.path.isdir(os.path.join(cgroup_root, "cpu"))
    ):
        return 1
    if os.path.isfile(os.path.join(cgroup_root, "cgroup.controllers")):
        return 2
    return 1


def _resolve_device_name(maj_min: str, sys_block_dir: str) -> str:
    dev_link = os.path.join(sys_block_dir, maj_min)
    try:
        target = os.path.realpath(dev_link)
        name = os.path.basename(target)
        if name:
            return name
    except OSError:
        pass
    return maj_min


def _parse_v1_blkio_rw(path: str, sys_block_dir: str) -> Dict[str, Tuple[int, int]]:
    """Return {device_name: (read_val, write_val)} from blkio io_service_bytes / io_serviced."""
    devices = {}  # type: Dict[str, List[int]]
    raw = _read_text(path)
    if not raw:
        return {}
    for line in raw.splitlines():
        parts = line.strip().split()
        if len(parts) != 3:
            continue
        maj_min, op, val_str = parts[0], parts[1], parts[2]
        if op not in ("Read", "Write"):
            continue
        try:
            val = int(val_str)
        except ValueError:
            continue
        dev = _resolve_device_name(maj_min, sys_block_dir)
        entry = devices.setdefault(dev, [0, 0])
        if op == "Read":
            entry[0] += val
        else:
            entry[1] += val
    return {dev: (pair[0], pair[1]) for dev, pair in devices.items()}


def _parse_v1_bps_limits(path: str, sys_block_dir: str) -> Dict[str, int]:
    """Return {device_name: bps_limit} from blkio.throttle.{read,write}_bps_device."""
    limits = {}  # type: Dict[str, int]
    raw = _read_text(path)
    if not raw:
        return limits
    for line in raw.splitlines():
        parts = line.strip().split()
        if len(parts) != 2:
            continue
        try:
            bps = int(parts[1])
        except ValueError:
            continue
        dev = _resolve_device_name(parts[0], sys_block_dir)
        limits[dev] = bps
    return limits


def _systemctl_control_group(unit: str) -> Optional[str]:
    try:
        proc = subprocess.run(
            ["systemctl", "show", "-p", "ControlGroup", "--value", unit],
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            universal_newlines=True,
            timeout=3,
        )
        if proc.returncode == 0:
            val = proc.stdout.strip().lstrip("/")
            if val:
                return val
    except (OSError, subprocess.SubprocessError):
        pass
    return None


def _count_oom_in_kernel_log(unit: str, dmesg_file: Optional[str]) -> Optional[int]:
    """Fallback OOM kill counter for CentOS 7 kernels lacking memory.oom_control oom_kill."""
    text = None  # type: Optional[str]
    if dmesg_file:
        text = _read_text(dmesg_file)
    else:
        try:
            proc = subprocess.run(
                ["journalctl", "-k", "--since", "24 hours ago", "--no-pager"],
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                universal_newlines=True,
                timeout=5,
            )
            if proc.returncode == 0:
                text = proc.stdout
        except (OSError, subprocess.SubprocessError):
            return None
    if text is None:
        return None
    unit_stem = unit.replace(".service", "").lower()
    count = 0
    for line in text.splitlines():
        match = _OOM_LINE_RE.search(line)
        if not match:
            continue
        comm = match.group(1).lower()
        line_lower = line.lower()
        if "mysqld" in comm or "mariadbd" in comm or unit_stem in line_lower:
            count += 1
    return count


def _discover_units(cgroup_root: str, version: int, unit_glob: str) -> List[str]:
    units = []  # type: List[str]
    seen = set()
    search_dirs = []  # type: List[str]
    if version == 1:
        for sub in ("memory", "cpu,cpuacct", "cpu", "blkio"):
            search_dirs.append(os.path.join(cgroup_root, sub, "system.slice"))
    else:
        search_dirs.append(os.path.join(cgroup_root, "system.slice"))
    for base in search_dirs:
        if not os.path.isdir(base):
            continue
        try:
            for name in sorted(os.listdir(base)):
                if fnmatch.fnmatch(name, unit_glob) and name not in seen:
                    if os.path.isdir(os.path.join(base, name)):
                        seen.add(name)
                        units.append(name)
        except OSError:
            continue
    return units


def _first_existing_dir(candidates: List[str]) -> Optional[str]:
    for path in candidates:
        if os.path.isdir(path):
            return path
    return None


def _collect_v1_unit(
    unit: str,
    rel_or_abs: str,
    cgroup_root: str,
    sys_block_dir: str,
    dmesg_file: Optional[str],
) -> Tuple[List[Tuple[str, Dict[str, str], float]], bool]:
    samples = []  # type: List[Tuple[str, Dict[str, str], float]]
    rel = rel_or_abs.lstrip("/")
    is_abs = os.path.isabs(rel_or_abs)

    if is_abs:
        cpu_dir = rel_or_abs if os.path.isdir(rel_or_abs) else None
        cpuacct_dir = cpu_dir
        mem_dir = cpu_dir
        blkio_dir = cpu_dir
    else:
        cpu_dir = _first_existing_dir([
            os.path.join(cgroup_root, "cpu,cpuacct", rel),
            os.path.join(cgroup_root, "cpu", rel),
        ])
        cpuacct_dir = _first_existing_dir([
            os.path.join(cgroup_root, "cpu,cpuacct", rel),
            os.path.join(cgroup_root, "cpuacct", rel),
        ])
        mem_dir = _first_existing_dir([os.path.join(cgroup_root, "memory", rel)])
        blkio_dir = _first_existing_dir([os.path.join(cgroup_root, "blkio", rel)])

    found_any = any(d is not None for d in (cpu_dir, cpuacct_dir, mem_dir, blkio_dir))
    base_labels = {"unit": unit}
    samples.append(("mysql_cgroup_collector_up", base_labels, 1.0 if found_any else 0.0))
    if not found_any:
        return samples, False

    # CPU
    if cpuacct_dir:
        usage_ns = _read_int(os.path.join(cpuacct_dir, "cpuacct.usage"))
        if usage_ns is not None:
            samples.append(("mysql_cgroup_cpu_usage_seconds_total", base_labels, usage_ns / 1e9))
    if cpu_dir:
        quota_us = _read_int(os.path.join(cpu_dir, "cpu.cfs_quota_us"))
        period_us = _read_int(os.path.join(cpu_dir, "cpu.cfs_period_us"))
        if quota_us is not None and period_us and period_us > 0:
            cores = (quota_us / float(period_us)) if quota_us > 0 else 0.0
            samples.append(("mysql_cgroup_cpu_quota_cores", base_labels, cores))
        cpu_stat = _read_kv_ints(os.path.join(cpu_dir, "cpu.stat"))
        if "nr_periods" in cpu_stat:
            samples.append(("mysql_cgroup_cpu_periods_total", base_labels, float(cpu_stat["nr_periods"])))
        if "nr_throttled" in cpu_stat:
            samples.append(("mysql_cgroup_cpu_throttled_periods_total", base_labels, float(cpu_stat["nr_throttled"])))
        if "throttled_time" in cpu_stat:
            samples.append(("mysql_cgroup_cpu_throttled_seconds_total", base_labels, cpu_stat["throttled_time"] / 1e9))

    # Memory
    if mem_dir:
        limit_b = _read_int(os.path.join(mem_dir, "memory.limit_in_bytes"))
        if limit_b is not None:
            effective_limit = 0.0 if limit_b >= _UNLIMITED_MEM_THRESHOLD else float(limit_b)
            samples.append(("mysql_cgroup_memory_limit_bytes", base_labels, effective_limit))
        usage_b = _read_int(os.path.join(mem_dir, "memory.usage_in_bytes"))
        mem_stat = _read_kv_ints(os.path.join(mem_dir, "memory.stat"))
        rss_b = mem_stat.get("total_rss", mem_stat.get("rss"))
        cache_b = mem_stat.get("total_cache", mem_stat.get("cache"))
        inactive_file_b = mem_stat.get("total_inactive_file", mem_stat.get("inactive_file"))
        if usage_b is not None:
            samples.append(("mysql_cgroup_memory_usage_bytes", base_labels, float(usage_b)))
            if inactive_file_b is not None:
                working_set = max(0, usage_b - inactive_file_b)
            elif cache_b is not None:
                working_set = max(0, usage_b - cache_b)
            else:
                working_set = usage_b
            samples.append(("mysql_cgroup_memory_working_set_bytes", base_labels, float(working_set)))
        if rss_b is not None:
            samples.append(("mysql_cgroup_memory_rss_bytes", base_labels, float(rss_b)))
        if cache_b is not None:
            samples.append(("mysql_cgroup_memory_cache_bytes", base_labels, float(cache_b)))

        failcnt = _read_int(os.path.join(mem_dir, "memory.failcnt"))
        if failcnt is not None:
            samples.append(("mysql_cgroup_memory_failcnt_total", base_labels, float(failcnt)))

        oom_ctrl = _read_kv_ints(os.path.join(mem_dir, "memory.oom_control"))
        if "under_oom" in oom_ctrl:
            samples.append(("mysql_cgroup_memory_under_oom", base_labels, float(oom_ctrl["under_oom"])))
        if "oom_kill" in oom_ctrl:
            samples.append(("mysql_cgroup_oom_kills_total", base_labels, float(oom_ctrl["oom_kill"])))
        else:
            fallback_oom = _count_oom_in_kernel_log(unit, dmesg_file)
            if fallback_oom is not None:
                samples.append(("mysql_cgroup_oom_kills_total", base_labels, float(fallback_oom)))

    # BlockIO
    if blkio_dir:
        io_bytes = _parse_v1_blkio_rw(os.path.join(blkio_dir, "blkio.throttle.io_service_bytes"), sys_block_dir)
        if not io_bytes:
            io_bytes = _parse_v1_blkio_rw(os.path.join(blkio_dir, "blkio.io_service_bytes_recursive"), sys_block_dir)
        for dev, (r_b, w_b) in sorted(io_bytes.items()):
            lbl = {"unit": unit, "device": dev}
            samples.append(("mysql_cgroup_blkio_read_bytes_total", lbl, float(r_b)))
            samples.append(("mysql_cgroup_blkio_write_bytes_total", lbl, float(w_b)))

        io_ops = _parse_v1_blkio_rw(os.path.join(blkio_dir, "blkio.throttle.io_serviced"), sys_block_dir)
        for dev, (r_ops, w_ops) in sorted(io_ops.items()):
            lbl = {"unit": unit, "device": dev}
            samples.append(("mysql_cgroup_blkio_read_iops_total", lbl, float(r_ops)))
            samples.append(("mysql_cgroup_blkio_write_iops_total", lbl, float(w_ops)))

        r_limits = _parse_v1_bps_limits(os.path.join(blkio_dir, "blkio.throttle.read_bps_device"), sys_block_dir)
        for dev, bps in sorted(r_limits.items()):
            samples.append(("mysql_cgroup_blkio_read_bps_limit_bytes", {"unit": unit, "device": dev}, float(bps)))

        w_limits = _parse_v1_bps_limits(os.path.join(blkio_dir, "blkio.throttle.write_bps_device"), sys_block_dir)
        for dev, bps in sorted(w_limits.items()):
            samples.append(("mysql_cgroup_blkio_write_bps_limit_bytes", {"unit": unit, "device": dev}, float(bps)))

    return samples, True


def _collect_v2_unit(
    unit: str,
    rel_or_abs: str,
    cgroup_root: str,
    sys_block_dir: str,
) -> Tuple[List[Tuple[str, Dict[str, str], float]], bool]:
    samples = []  # type: List[Tuple[str, Dict[str, str], float]]
    unit_dir = rel_or_abs if os.path.isabs(rel_or_abs) else os.path.join(cgroup_root, rel_or_abs.lstrip("/"))
    base_labels = {"unit": unit}
    if not os.path.isdir(unit_dir):
        samples.append(("mysql_cgroup_collector_up", base_labels, 0.0))
        return samples, False
    samples.append(("mysql_cgroup_collector_up", base_labels, 1.0))

    # CPU
    cpu_stat = _read_kv_ints(os.path.join(unit_dir, "cpu.stat"))
    if "usage_usec" in cpu_stat:
        samples.append(("mysql_cgroup_cpu_usage_seconds_total", base_labels, cpu_stat["usage_usec"] / 1e6))
    if "nr_periods" in cpu_stat:
        samples.append(("mysql_cgroup_cpu_periods_total", base_labels, float(cpu_stat["nr_periods"])))
    if "nr_throttled" in cpu_stat:
        samples.append(("mysql_cgroup_cpu_throttled_periods_total", base_labels, float(cpu_stat["nr_throttled"])))
    if "throttled_usec" in cpu_stat:
        samples.append(("mysql_cgroup_cpu_throttled_seconds_total", base_labels, cpu_stat["throttled_usec"] / 1e6))
    cpu_max = _read_text(os.path.join(unit_dir, "cpu.max"))
    if cpu_max:
        parts = cpu_max.split()
        if len(parts) >= 2:
            if parts[0] == "max":
                samples.append(("mysql_cgroup_cpu_quota_cores", base_labels, 0.0))
            else:
                try:
                    q, p = int(parts[0]), int(parts[1])
                    if p > 0:
                        samples.append(("mysql_cgroup_cpu_quota_cores", base_labels, q / float(p)))
                except ValueError:
                    pass

    # Memory
    mem_cur = _read_int(os.path.join(unit_dir, "memory.current"))
    mem_max_raw = _read_text(os.path.join(unit_dir, "memory.max"))
    if mem_max_raw is not None:
        if mem_max_raw == "max":
            samples.append(("mysql_cgroup_memory_limit_bytes", base_labels, 0.0))
        else:
            try:
                samples.append(("mysql_cgroup_memory_limit_bytes", base_labels, float(int(mem_max_raw))))
            except ValueError:
                pass
    mem_stat = _read_kv_ints(os.path.join(unit_dir, "memory.stat"))
    if mem_cur is not None:
        samples.append(("mysql_cgroup_memory_usage_bytes", base_labels, float(mem_cur)))
        inactive_file = mem_stat.get("inactive_file", 0)
        samples.append(("mysql_cgroup_memory_working_set_bytes", base_labels, float(max(0, mem_cur - inactive_file))))
    if "anon" in mem_stat:
        samples.append(("mysql_cgroup_memory_rss_bytes", base_labels, float(mem_stat["anon"])))
    if "file" in mem_stat:
        samples.append(("mysql_cgroup_memory_cache_bytes", base_labels, float(mem_stat["file"])))

    mem_events = _read_kv_ints(os.path.join(unit_dir, "memory.events"))
    if "high" in mem_events:
        samples.append(("mysql_cgroup_memory_failcnt_total", base_labels, float(mem_events["high"])))
    if "oom_kill" in mem_events:
        samples.append(("mysql_cgroup_oom_kills_total", base_labels, float(mem_events["oom_kill"])))
    if "oom" in mem_events:
        samples.append(("mysql_cgroup_memory_under_oom", base_labels, 0.0))

    # IO
    io_stat_raw = _read_text(os.path.join(unit_dir, "io.stat"))
    if io_stat_raw:
        for line in io_stat_raw.splitlines():
            parts = line.strip().split()
            if not parts:
                continue
            dev = _resolve_device_name(parts[0], sys_block_dir)
            kv = {}  # type: Dict[str, int]
            for token in parts[1:]:
                if "=" in token:
                    k, v = token.split("=", 1)
                    try:
                        kv[k] = int(v)
                    except ValueError:
                        continue
            lbl = {"unit": unit, "device": dev}
            if "rbytes" in kv:
                samples.append(("mysql_cgroup_blkio_read_bytes_total", lbl, float(kv["rbytes"])))
            if "wbytes" in kv:
                samples.append(("mysql_cgroup_blkio_write_bytes_total", lbl, float(kv["wbytes"])))
            if "rios" in kv:
                samples.append(("mysql_cgroup_blkio_read_iops_total", lbl, float(kv["rios"])))
            if "wios" in kv:
                samples.append(("mysql_cgroup_blkio_write_iops_total", lbl, float(kv["wios"])))

    io_max_raw = _read_text(os.path.join(unit_dir, "io.max"))
    if io_max_raw:
        for line in io_max_raw.splitlines():
            parts = line.strip().split()
            if not parts:
                continue
            dev = _resolve_device_name(parts[0], sys_block_dir)
            lbl = {"unit": unit, "device": dev}
            for token in parts[1:]:
                if token.startswith("rbps=") and token[5:] != "max":
                    try:
                        samples.append(("mysql_cgroup_blkio_read_bps_limit_bytes", lbl, float(int(token[5:]))))
                    except ValueError:
                        pass
                elif token.startswith("wbps=") and token[5:] != "max":
                    try:
                        samples.append(("mysql_cgroup_blkio_write_bps_limit_bytes", lbl, float(int(token[5:]))))
                    except ValueError:
                        pass

    return samples, True


_METRIC_META = {
    "mysql_cgroup_collector_up": ("gauge", "Whether cgroup metrics were collected for the systemd unit."),
    "mysql_cgroup_collector_timestamp_seconds": ("gauge", "Unix timestamp when mysql_cgroup_exporter last ran."),
    "mysql_cgroup_cpu_usage_seconds_total": ("counter", "Cumulative CPU time consumed by the MySQL cgroup in seconds."),
    "mysql_cgroup_cpu_quota_cores": ("gauge", "Configured CPU quota in cores (0 means unlimited)."),
    "mysql_cgroup_cpu_periods_total": ("counter", "Total CFS enforcement periods."),
    "mysql_cgroup_cpu_throttled_periods_total": ("counter", "CFS periods where the MySQL cgroup was throttled."),
    "mysql_cgroup_cpu_throttled_seconds_total": ("counter", "Cumulative CPU throttle time in seconds."),
    "mysql_cgroup_memory_limit_bytes": ("gauge", "Configured cgroup memory limit in bytes (0 means unlimited)."),
    "mysql_cgroup_memory_usage_bytes": ("gauge", "Current total cgroup memory usage including page cache in bytes."),
    "mysql_cgroup_memory_working_set_bytes": ("gauge", "Estimated active working set memory (usage minus inactive_file)."),
    "mysql_cgroup_memory_rss_bytes": ("gauge", "Anonymous RSS memory usage in bytes."),
    "mysql_cgroup_memory_cache_bytes": ("gauge", "Page cache memory usage in bytes."),
    "mysql_cgroup_memory_failcnt_total": ("counter", "Memory limit hit count (v1 failcnt / v2 memory.events high)."),
    "mysql_cgroup_memory_under_oom": ("gauge", "Whether the cgroup is currently under OOM (1 or 0)."),
    "mysql_cgroup_oom_kills_total": ("counter", "Total OOM kills recorded for this MySQL cgroup."),
    "mysql_cgroup_blkio_read_bytes_total": ("counter", "Cumulative block device bytes read by the MySQL cgroup."),
    "mysql_cgroup_blkio_write_bytes_total": ("counter", "Cumulative block device bytes written by the MySQL cgroup."),
    "mysql_cgroup_blkio_read_iops_total": ("counter", "Cumulative block device read operations."),
    "mysql_cgroup_blkio_write_iops_total": ("counter", "Cumulative block device write operations."),
    "mysql_cgroup_blkio_read_bps_limit_bytes": ("gauge", "Configured BlockIO read bandwidth limit in bytes/sec."),
    "mysql_cgroup_blkio_write_bps_limit_bytes": ("gauge", "Configured BlockIO write bandwidth limit in bytes/sec."),
}


def format_prometheus_text(
    samples: List[Tuple[str, Dict[str, str], float]],
    now_ts: Optional[float] = None,
) -> str:
    ts = time.time() if now_ts is None else now_ts
    grouped = {}  # type: Dict[str, List[Tuple[Dict[str, str], float]]]
    for name, labels, value in samples:
        grouped.setdefault(name, []).append((labels, value))
    grouped.setdefault("mysql_cgroup_collector_timestamp_seconds", []).append(({}, ts))

    lines = []  # type: List[str]
    for name in sorted(grouped.keys()):
        mtype, help_text = _METRIC_META.get(name, ("gauge", ""))
        if help_text:
            lines.append("# HELP {} {}".format(name, help_text))
        lines.append("# TYPE {} {}".format(name, mtype))
        for labels, val in grouped[name]:
            if labels:
                label_str = ",".join(
                    '{}="{}"'.format(k, _escape_label(str(v)))
                    for k, v in sorted(labels.items())
                )
                sample_name = "{}{{{}}}".format(name, label_str)
            else:
                sample_name = name
            if name == "mysql_cgroup_collector_timestamp_seconds":
                val_str = str(int(val))
            elif isinstance(val, float) and val.is_integer():
                val_str = str(int(val))
            elif abs(val) >= 1000:
                val_str = "{:.2f}".format(val).rstrip("0").rstrip(".")
            else:
                val_str = "{:.6g}".format(val)
            lines.append("{} {}".format(sample_name, val_str))
    return "\n".join(lines) + "\n"


def collect_metrics(
    units: Optional[List[str]] = None,
    unit_glob: str = "mysqld*.service",
    cgroup_root: str = "/sys/fs/cgroup",
    sys_block_dir: str = "/sys/dev/block",
    dmesg_file: Optional[str] = None,
    cgroup_overrides: Optional[Dict[str, str]] = None,
    cgroup_version: Optional[int] = None,
) -> List[Tuple[str, Dict[str, str], float]]:
    version = cgroup_version if cgroup_version in (1, 2) else _detect_cgroup_version(cgroup_root)
    overrides = cgroup_overrides or {}

    target_units = []  # type: List[str]
    if units:
        target_units.extend([u.strip() for u in units if u.strip()])
    for u in sorted(overrides.keys()):
        if u not in target_units:
            target_units.append(u)
    if not target_units:
        target_units = _discover_units(cgroup_root, version, unit_glob)

    all_samples = []  # type: List[Tuple[str, Dict[str, str], float]]
    for unit in target_units:
        rel_or_abs = overrides.get(unit)
        if not rel_or_abs:
            rel_or_abs = _systemctl_control_group(unit) or ("system.slice/" + unit)
        if version == 1:
            unit_samples, _ = _collect_v1_unit(unit, rel_or_abs, cgroup_root, sys_block_dir, dmesg_file)
        else:
            unit_samples, _ = _collect_v2_unit(unit, rel_or_abs, cgroup_root, sys_block_dir)
        all_samples.extend(unit_samples)
    return all_samples


def write_atomic(path: str, content: str) -> None:
    parent = os.path.dirname(os.path.abspath(path))
    if parent and not os.path.isdir(parent):
        os.makedirs(parent, exist_ok=True)
    tmp_path = path + ".tmp"
    with open(tmp_path, "w", encoding="utf-8") as fh:
        fh.write(content)
    os.replace(tmp_path, path)


def _parse_listen_addr(addr: str) -> Tuple[str, int]:
    raw = addr.strip()
    if raw.startswith("[") and "]:" in raw:
        host_part, port_part = raw[1:].rsplit("]:", 1)
    elif ":" in raw:
        host_part, port_part = raw.rsplit(":", 1)
    else:
        raise ValueError("Invalid --listen-addr '{}', expected host:port (e.g. 127.0.0.1:9205)".format(addr))
    host = host_part.strip() or "0.0.0.0"
    port = int(port_part.strip())
    if port <= 0 or port > 65535:
        raise ValueError("Invalid port {} in --listen-addr '{}'".format(port, addr))
    return host, port


def _serve_http(
    listen_addr: str,
    units: Optional[List[str]],
    unit_glob: str,
    cgroup_root: str,
    sys_block_dir: str,
    dmesg_file: Optional[str],
    overrides: Dict[str, str],
) -> None:
    host, port = _parse_listen_addr(listen_addr)

    class _MetricsHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            path = self.path.split("?", 1)[0]
            if path == "/metrics":
                samples = collect_metrics(
                    units=units,
                    unit_glob=unit_glob,
                    cgroup_root=cgroup_root,
                    sys_block_dir=sys_block_dir,
                    dmesg_file=dmesg_file,
                    cgroup_overrides=overrides,
                )
                body = format_prometheus_text(samples).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            elif path == "/healthz":
                body = b"ok\n"
                self.send_response(200)
                self.send_header("Content-Type", "text/plain; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            else:
                body = b"not found\n"
                self.send_response(404)
                self.send_header("Content-Type", "text/plain; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        def log_message(self, format: str, *args) -> None:  # noqa: A002
            return

    server = HTTPServer((host, port), _MetricsHandler)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


def _parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Export MySQL systemd cgroup v1 (CentOS 7) / v2 metrics for node_exporter textfile or PMM external scrape."
    )
    parser.add_argument("--units", default="", help="Comma-separated systemd unit names (e.g. mysqld.service).")
    parser.add_argument("--unit-glob", default="mysqld*.service", help="Auto-discovery glob under system.slice/.")
    parser.add_argument("--cgroup-root", default="/sys/fs/cgroup", help="cgroup sysfs root path.")
    parser.add_argument("--sys-block-dir", default="/sys/dev/block", help="Path to /sys/dev/block for maj:min lookup.")
    parser.add_argument("--dmesg-file", default=None, help="Optional kernel log file for CentOS 7 OOM fallback.")
    parser.add_argument(
        "--cgroup-path",
        action="append",
        default=[],
        help="Explicit unit=/path override (repeatable).",
    )
    parser.add_argument(
        "--output",
        default="/var/lib/node_exporter/textfile_collector/mysql_cgroup.prom",
        help="Output .prom file path ('-' for stdout).",
    )
    parser.add_argument(
        "--listen-addr",
        default="",
        help="Optional HTTP listen address (e.g. 127.0.0.1:9205) to serve /metrics for PMM external exporter.",
    )
    return parser.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> int:
    args = _parse_args(argv)
    units = [u.strip() for u in args.units.split(",") if u.strip()] if args.units else None
    overrides = {}  # type: Dict[str, str]
    for item in args.cgroup_path:
        if "=" in item:
            k, v = item.split("=", 1)
            overrides[k.strip()] = v.strip()

    if args.listen_addr:
        _serve_http(
            listen_addr=args.listen_addr,
            units=units,
            unit_glob=args.unit_glob,
            cgroup_root=args.cgroup_root,
            sys_block_dir=args.sys_block_dir,
            dmesg_file=args.dmesg_file,
            overrides=overrides,
        )
        return 0

    samples = collect_metrics(
        units=units,
        unit_glob=args.unit_glob,
        cgroup_root=args.cgroup_root,
        sys_block_dir=args.sys_block_dir,
        dmesg_file=args.dmesg_file,
        cgroup_overrides=overrides,
    )
    output_text = format_prometheus_text(samples)
    if args.output == "-":
        sys.stdout.write(output_text)
    else:
        write_atomic(args.output, output_text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
