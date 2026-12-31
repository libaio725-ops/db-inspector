# CentOS 7 systemd cgroup v1 采集部署指南

本方案无需新装 `cAdvisor`，直接复用现有 `node_exporter` 的 `--collector.textfile.directory`，通过零依赖 Python 3.6+ 脚本 [mysql_cgroup_exporter.py](../../scripts/mysql_cgroup_exporter.py) 导出 MySQL 所在 systemd unit 的 **CPU / 内存 / BlockIO / OOM** 指标。

## 1. systemd 配置与导出指标映射

| CentOS 7 systemd 配置项 | 对应 cgroup v1 文件 | 导出的 Prometheus 指标 |
| :--- | :--- | :--- |
| `CPUAccounting=true`<br>`CPUQuota=400%` | `cpuacct.usage`、`cpu.cfs_quota_us`、`cpu.cfs_period_us`、`cpu.stat` | `mysql_cgroup_cpu_usage_seconds_total`<br>`mysql_cgroup_cpu_quota_cores` (`4`)<br>`mysql_cgroup_cpu_throttled_periods_total`<br>`mysql_cgroup_cpu_periods_total` |
| `MemoryAccounting=true`<br>`MemoryLimit=4G` | `memory.limit_in_bytes`、`memory.usage_in_bytes`、`memory.stat` (`total_inactive_file` / `total_rss`)、`memory.failcnt`、`memory.oom_control`（或 `journalctl -k` 兜底） | `mysql_cgroup_memory_limit_bytes` (`4294967296`)<br>`mysql_cgroup_memory_working_set_bytes`（剔除可回收 page cache）<br>`mysql_cgroup_memory_failcnt_total`<br>`mysql_cgroup_memory_under_oom`<br>`mysql_cgroup_oom_kills_total` |
| `BlockIOAccounting=true`<br>`BlockIOReadBandwidth=/dev/sdb 10M`<br>`BlockIOWriteBandwidth=/dev/sdb 10M` | `blkio.throttle.io_service_bytes`、`blkio.throttle.io_serviced`、`blkio.throttle.read_bps_device`、`blkio.throttle.write_bps_device` | `mysql_cgroup_blkio_read_bytes_total{device="sdb"}`<br>`mysql_cgroup_blkio_write_bytes_total{device="sdb"}`<br>`mysql_cgroup_blkio_read_bps_limit_bytes{device="sdb"}` (`10485760`)<br>`mysql_cgroup_blkio_write_bps_limit_bytes{device="sdb"}` (`10485760`) |

> [!TIP]
> 在较老的 CentOS 7 3.10 内核上，`/sys/fs/cgroup/memory/.../memory.oom_control` 可能没有 `oom_kill` 字段。脚本会自动回退解析 `journalctl -k --since "24 hours ago"` 中匹配 `mysqld` 的 OOMKill 记录并导出 `mysql_cgroup_oom_kills_total`。

## 2. 部署步骤（每台 MySQL 宿主机）

1. **开启 `node_exporter` textfile 目录**：
   ```bash
   mkdir -p /var/lib/node_exporter/textfile_collector
   # 在 node_exporter 启动参数中增加：
   # --collector.textfile.directory=/var/lib/node_exporter/textfile_collector
   ```
2. **安装脚本并试跑一次**：
   ```bash
   mkdir -p /opt/db-inspector/scripts
   cp scripts/mysql_cgroup_exporter.py /opt/db-inspector/scripts/
   chmod +x /opt/db-inspector/scripts/mysql_cgroup_exporter.py

   # 手动指定 unit 测试输出（多实例示例）
   python3 /opt/db-inspector/scripts/mysql_cgroup_exporter.py \
     --units mysqld@3306.service,mysqld@3307.service --output -
   ```
3. **配置定时采集（二选一）**：
   - **systemd timer（推荐，每 30 秒）**：
     ```bash
     cp deploy/centos7-cgroup/mysql-cgroup-exporter.service /etc/systemd/system/
     cp deploy/centos7-cgroup/mysql-cgroup-exporter.timer /etc/systemd/system/
     # 多实例可编辑 service 中的 --unit-glob 或改用 --units
     systemctl daemon-reload
     systemctl enable --now mysql-cgroup-exporter.timer
     ```
   - **cron 兜底（每分钟）**：
     ```cron
     * * * * * /usr/bin/python3 /opt/db-inspector/scripts/mysql_cgroup_exporter.py --unit-glob 'mysqld*.service' --output /var/lib/node_exporter/textfile_collector/mysql_cgroup.prom >/dev/null 2>&1
     ```

## 3. 在 `instances.yaml` 中绑定 `systemd_unit`

单机多实例务必显式填写 `systemd_unit`，巡检引擎会按 `unit` 标签精确归属告警，杜绝串台：

```yaml
instances:
  - id: order-mysql-01-m
    host: 10.10.1.11
    port: 3306
    prom_mysql_instance: "10.10.1.11:9104"
    prom_node_instance: "10.10.1.11:9100"
    systemd_unit: "mysqld@3306.service"
```

## 4. 纯 PMM 模式接入（可选）

如果环境中**只有 PMM** 而没有独立 Prometheus / `node_exporter` textfile 目录，可直接以 HTTP 模式启动导出脚本并注册为 PMM external exporter：

```bash
# 1. 启动零依赖 HTTP /metrics 服务（默认仅监听本机回环地址）
python3 /opt/db-inspector/scripts/mysql_cgroup_exporter.py \
  --units mysqld@3306.service --listen-addr 127.0.0.1:9205

# 2. 注册到 PMM Agent，自动附带 node_name 标签并写入 PMM VictoriaMetrics
pmm-admin add external \
  --service-name=order-mysql-01-cgroup \
  --listen-port=9205 \
  --metrics-path=/metrics \
  --scheme=http
```

并在 `settings.local.yaml` 与 `instances.local.yaml` 中切换为纯 PMM 模式：

```yaml
# settings.local.yaml
prometheus:
  mode: "pmm" # 自动复用 <pmm.base_url>/prometheus，并按 service_name / node_name 匹配
pmm:
  enabled: true
  base_url: "https://pmm.internal"
  auth_mode: "basic"
  user: "admin"
  password_ref: "env:PMM_PASSWORD"
  verify_tls: false

# instances.local.yaml
instances:
  - id: order-mysql-01-m
    host: 10.10.1.11
    port: 3306
    pmm_service_name: "order-mysql-01-m"
    pmm_node_name: "db-host-01"
    systemd_unit: "mysqld@3306.service"
```

