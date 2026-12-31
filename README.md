# db-inspector

面向大规模异构数据库集群（MySQL、TiDB、Oracle、云上 RDS）及同步链路（主从复制、TiDB Drainer、OGG、云上 DTS）的**每日自动化巡检平台**。

核心理念：**实时告警抓“症状”，定时巡检抓“病因、趋势与盲区”**；坚持“能查监控就不连库、异常收敛不刷屏、资产清单唯一驱动”。

## 文档索引

- 📐 [一期架构设计方案（MySQL MVP · 复用现有 Prometheus）](docs/design/v1-mysql-mvp.md)
- 📐 [二期设计方案（核心 MySQL 按需接入 PMM 3 QAN）](docs/design/v2-pmm3-qan.md)
- 📐 [三期设计方案（异构数据库与跨引擎同步链路扩展）](docs/design/v3-heterogeneous-and-synclinks.md)
- 🧰 [CentOS 7 systemd cgroup v1/v2 采集部署指南（CPU/内存/IO/OOM）](deploy/centos7-cgroup/README.md)

## 核心设计特点

1. **复用现有监控底座，避免重复建设**：一期通道 A（~85%）直接批量调用现有 Prometheus（`mysqld_exporter` + `node_exporter`）Instant Query，零 Agent 改造；PMM 3 按需作为核心库 QAN 诊断工具解耦接入。
2. **最小权限与 MySQL 5.7 生产安全保护**：通道 B 只读直连仅需 `PROCESS` + `REPLICATION CLIENT`（严禁 `SELECT ON *.*`），且避免在 5.7 高占比环境高频扫描 `information_schema.TABLES`。
3. **面向异构扩展的插件化架构**：拆分 `instances.yaml` 与 `sync_links.yaml`，通过 `collectors/registry.py` 统一调度 MySQL / TiDB / Oracle / RDS 与 Drainer / OGG / DTS 同步链路。
4. **可追溯、可观测的运维闭环**：历史快照、参数 Diff 与连续未恢复计数落入内部运维 MySQL；群聊仅推 P0/P1 收敛摘要与 Nginx HTML 完整报告链接；内置巡检死信探活指标防漏跑。

## 迭代路线

- [x] **Phase 0**：架构评审与一期 MVP 设计定稿（[设计文档](docs/design/v1-mysql-mvp.md)）
- [x] **Phase 1**：MySQL 每日巡检 MVP 代码落地（Prometheus 批量采集 + 只读轻量直连 + 运维 MySQL 基线 + 群推送、Nginx HTML 归档、连续未恢复追踪与 5.7 安全离线自增扫描）
- [x] **Phase 2**：核心 MySQL 按需接入 PMM 3（QAN）并与巡检报告联动（[设计文档](docs/design/v2-pmm3-qan.md)）
- [x] **Phase 3**：扩展 TiDB / Oracle / 云上 RDS 与 Drainer / OGG / DTS 同步链路插件（[设计文档](docs/design/v3-heterogeneous-and-synclinks.md)）

## 快速开始

### 1. 本地环境安装与 Mock 干跑演示

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt

# 运行单元与端到端测试
.venv/bin/pytest -v

# 使用内置 Mock 数据干跑，输出群聊收敛摘要并在 reports/ 生成 HTML 报告
.venv/bin/python inspect_run.py --dry-run --mock

# 局部业务线筛选 + 仅通道 A 验证
.venv/bin/python inspect_run.py --dry-run --mock --biz order --skip-direct

# 按引擎筛选巡检（mysql,tidb,oracle,rds_mysql）
.venv/bin/python inspect_run.py --engine tidb,oracle --config-dir deploy/testbed/config --dry-run

# 每周离线自增水位巡检（强制跳过 MySQL 5.7 主库）
.venv/bin/python inspect_run.py --mode weekly-autoinc --dry-run
```

### 2. 切换至内网试点环境

1. **初始化运维库与最小权限账号**：参考 [sql/schema.sql](sql/schema.sql) 在内部运维 MySQL 建库建表，并在目标 MySQL 创建仅含 `PROCESS, REPLICATION CLIENT` 权限的 `db_inspect` 账号（严禁 `SELECT ON *.*`）。
2. **创建本地覆盖配置（已被 `.gitignore` 忽略）**：
   - `config/settings.local.yaml`：配置内网 Prometheus 地址、运维 MySQL、报告 URL、通知渠道（`wecom` / `dingtalk` / `feishu` / `generic`）与心跳 `.prom` 路径。
   - `config/instances.local.yaml` / `config/sync_links.local.yaml`：录入 15～20 套试点库与复制链路。
   - `config/rules.local.yaml`（按需）：根据内网 `mysqld_exporter` 实际指标前缀微调 PromQL。
3. **注入凭据环境变量并试点运行**：
   ```bash
   export PROMETHEUS_URL="http://prometheus.internal:9090"
   export OPS_DB_HOST="ops-mysql.internal"
   export OPS_DB_PASSWORD="..."
   export DB_INSPECT_DEFAULT_PWD="..."
   export NOTIFY_WEBHOOK_URL="..."

   # 先干跑确认输出无误，再去掉 --dry-run 启用落库、推送与心跳
   .venv/bin/python inspect_run.py --dry-run
   ```

### 3. 数据源双模式：独立 Prometheus / 纯 PMM

默认 `prometheus.mode: "standalone"` 对接独立 Prometheus（按 `instance` 标签匹配）。若现场仅部署了 Percona PMM（PMM 2/3），无需另建 Prometheus，直接切换到 `mode: "pmm"` 即可复用 PMM 内置 VictoriaMetrics（`<pmm.base_url>/prometheus`）并自动按 `service_name` / `node_name` 匹配指标、去重 `_hr`/`_mr`/`_lr` 多精度序列：

```yaml
# config/settings.local.yaml
prometheus:
  mode: "pmm" # standalone | pmm
  # base_url 留空或保持默认时自动推导为 <pmm.base_url>/prometheus
pmm:
  enabled: true
  base_url: "https://pmm.internal"
  auth_mode: "basic" # basic | bearer
  user: "admin"
  password_ref: "env:PMM_PASSWORD"
  verify_tls: false
```

```yaml
# config/instances.local.yaml（纯 PMM 模式下填写 pmm_service_name / pmm_node_name）
instances:
  - id: pay-mysql80-m
    host: 10.10.1.21
    port: 3306
    pmm_service_name: "pay-mysql80-m"
    pmm_node_name: "db-host-21"
    systemd_unit: "mysqld@3306.service"
```


