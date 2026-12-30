# MySQL 每日自动化巡检平台设计方案（一期 MVP · 复用现有 Prometheus）

> [!IMPORTANT]
> **核心架构原则**：**巡检底座与 QAN 解耦**。一期直接复用你现有的 Prometheus（`mysqld_exporter` + `node_exporter`）完成 85% 指标采集，零 Agent 改造即可上线；PMM 3 仅在后续作为核心库的 QAN 诊断工具按需接入，并通过巡检报告中的直达链接联动，避免重复建设与架构分裂。

---

## 1. 总体架构设计

整体采用**“统一资产驱动 + 双通道采集 + 运维 MySQL 基线比对 + 收敛报告与死信兜底”**的五层解耦架构。所有接口从第一天起按“多引擎 + 独立同步链路”抽象，二期接入 TiDB、Oracle、OGG、云上 DTS 时仅需新增 `collectors/` 插件，无需重构核心引擎。

```mermaid
flowchart LR
    subgraph Config["1. 资产与策略层 (Git YAML)"]
        A1["instances.yaml (实例清单)"]
        A2["sync_links.yaml (同步链路拓扑)"]
        A3["rules.yaml (PromQL/阈值/豁免)"]
        A4["baseline_vars.yaml (参数基线)"]
    end

    subgraph Engine["2. 巡检调度引擎 (Python + Cron/flock)"]
        B1["通道 A: Prometheus 批量查询 (85%)"]
        B2["通道 B: 只读轻量 SQL 直连 (15%)"]
        B3["规则评估 & 历史 Diff & 资产对账"]
    end

    subgraph Sources["数据源"]
        S1["现有 Prometheus (mysqld + node exporter)"]
        S2["IDC MySQL 5.7 / 8.0 / 8.4"]
    end

    subgraph Storage["3. 元数据与归档"]
        D1["运维 MySQL (巡检历史/参数快照)"]
        D2["内网 Nginx (完整 HTML 报告托管)"]
    end

    subgraph Output["4. 推送与自监控闭环"]
        O1["企微/钉钉/飞书群 (收敛摘要 + HTML链接 + PMM QAN链接)"]
        O2["死信探活 (Textfile/Pushgateway -> Alertmanager)"]
    end

    Config --> Engine
    B1 --> S1
    B2 --> S2
    B1 --> B3
    B2 --> B3
    B3 <--> D1
    B3 --> D2
    B3 --> O1
    Engine --> O2
```

### 关键技术决策说明

| 决策项 | 选型方案 | 理由 |
| :--- | :--- | :--- |
| **通道 A 数据源** | 直接对接现有 Prometheus (`/api/v1/query`) | 零新装 Agent，天然覆盖现有 IDC MySQL，且二期 TiDB/Oracle Exporter 也在同一套监控体系内 |
| **查询方式** | 统一用 **Instant Query + Range Vector 函数**（`max_over_time` / `increase` / `predict_linear`） | 避免拉取 200+ 实例 12h 原始 `query_range` 序列打慢 Prometheus，单次巡检仅需发 ~15 条批量 PromQL |
| **历史元数据库** | 复用现有**内部运维 MySQL**（而非 SQLite） | DBA 团队天然具备 MySQL 运维能力；零未来迁移成本，无并发写锁，可直接接入现有 Grafana 展示巡检趋势大盘 |
| **报告归档访问** | 巡检机本地落盘 + 只读内网 Nginx 静态托管 | 解决“群里发本地路径点不开”的痛点，点击摘要中的 URL 即可直接查阅完整 HTML 报告 |
| **巡检自监控** | `node_exporter` textfile（或 Pushgateway）心跳指标 | 防止巡检机宕机导致“没收到推送以为全正常”，超过 14 小时无成功记录由 Alertmanager 告警 |

---

## 2. 面向二期扩展的数据模型（Git 管理 YAML）

> [!TIP]
> **避坑关键**：把 `instances`（数据库实例）与 `sync_links`（同步链路）拆为两类一级配置。这样一期支持 MySQL 主从/多源复制，二期接入跨引擎的 **Oracle → OGG → MySQL**、**TiDB → Drainer → MySQL**、**云上 DTS** 时数据结构完全无需推倒重来。

### 2.1 实例资产清单 (`config/instances.yaml`)

```yaml
defaults:
  connect_timeout: 3
  read_timeout: 5
  data_mount: "/data"                 # 默认数据盘挂载点，单实例可覆盖
  credential_ref: "env:DB_INSPECT_DEFAULT_PWD"  # 试点期可用，正式期建议按业务组/Vault拆分

instances:
  - id: order-mysql-01-m
    engine: mysql                     # 预留: tidb / oracle / rds_mysql
    version: "5.7"                    # 用于 5.7 特殊保护策略与语法路由
    role: primary                     # primary / replica / standalone
    semi_sync: true                   # 是否启用了半同步复制校验
    env: prod
    biz: order
    host: 10.10.1.11
    port: 3306
    prom_mysql_instance: "10.10.1.11:9104"  # 对应 mysqld_exporter 的 instance 标签
    prom_node_instance: "10.10.1.11:9100"   # 对应 node_exporter 的 instance 标签
    data_mount: "/data/mysql"
    credential_ref: "env:DB_INSPECT_ORDER_PWD"
    pmm_service_name: ""              # 预留：后续接入 PMM 3 跑 QAN 后填入，自动生成报告跳转链接
    silences:                         # 带过期时间的临时白名单，防止长期漏报
      - rule: "slow_query_spike"
        reason: "大促压测已知慢查询"
        expires_at: "2027-01-15"

  - id: order-mysql-01-r1
    engine: mysql
    version: "5.7"
    role: replica
    semi_sync: false
    env: prod
    biz: order
    host: 10.10.1.12
    port: 3306
    prom_mysql_instance: "10.10.1.12:9104"
    prom_node_instance: "10.10.1.12:9100"
    credential_ref: "env:DB_INSPECT_ORDER_PWD"
    pmm_service_name: ""
    silences: []
```

### 2.2 独立同步链路配置 (`config/sync_links.yaml`)

```yaml
sync_links:
  - id: link-order-01-repl
    type: mysql_repl                  # 二期扩展: drainer / ogg / dts
    source_id: order-mysql-01-m
    target_id: order-mysql-01-r1
    channel: ""                       # 多源复制时填写 channel 名称
    max_lag_p1_sec: 30
    max_lag_p0_sec: 300
    heartbeat_table: ""               # 可选：如 ops_meta.heartbeat，二期或核心链路启用
```

---

## 3. 通道 A：基于现有 Prometheus 的 PromQL 规则清单

所有规则统一通过 Prometheus `/api/v1/query` 批量拉取（每次巡检约执行 14 条 PromQL，总耗时通常 < 3 秒），按 `instance` 标签映射回资产 ID。

> [!NOTE]
> 不同版本 `mysqld_exporter` 的部分指标前缀可能略有差异（例如 `mysql_slave_status_*`），建议将以下 PromQL 模板外置在 `config/rules.yaml` 中，上线前在 Prometheus Graph 逐条试跑微调。

| 类别 | 巡检项 | 推荐 PromQL（Instant Query） | 告警分级（默认参考阈值） |
| :--- | :--- | :--- | :--- |
| **存活与对账** | 实例存活 | `mysql_up == 0` | **P0**：宕机或 Exporter 异常 |
| **存活与对账** | 资产与监控双向对账 | `mysql_up`（提取全部 `instance` 标签与 YAML 做差集） | **P1**：漏加监控 / 幽灵实例 |
| **容量趋势** | 数据盘当前水位 | `100 * (1 - node_filesystem_avail_bytes{fstype!~"tmpfs\|overlay\|squashfs"} / node_filesystem_size_bytes{fstype!~"tmpfs\|overlay\|squashfs"})` | **P0**：> 85%<br>**P1**：> 75% |
| **容量趋势** | 磁盘 7 天写满预测 | `predict_linear(node_filesystem_avail_bytes{fstype!~"tmpfs\|overlay\|squashfs"}[7d], 7 * 86400) < 0 and (1 - node_filesystem_avail_bytes / node_filesystem_size_bytes) > 0.5` | **P1**：当前超 50% 且按 7 天线性趋势将在 7 天内写满 |
| **容量趋势** | 24h 空间异常突增 | `(node_filesystem_avail_bytes{fstype!~"tmpfs\|overlay\|squashfs"} offset 24h - node_filesystem_avail_bytes{fstype!~"tmpfs\|overlay\|squashfs"}) / node_filesystem_size_bytes * 100 > 10` | **P1**：单日磁盘占用暴增 > 10%（兜底防短期骤增被 7 天平滑掩盖） |
| **连接健康** | 近 12h 连接水位峰值 | `max_over_time((mysql_global_status_threads_connected / mysql_global_variables_max_connections * 100)[12h:1m])` | **P0**：> 85%<br>**P1**：> 70% |
| **连接健康** | 近 12h 异常拒绝连接 | `increase(mysql_global_status_aborted_connects[12h])` | **P1**：> 100 次 |
| **复制健康** | 主从线程断开 | `mysql_slave_status_slave_io_running == 0 or mysql_slave_status_slave_sql_running == 0` | **P0**：仅对 `role: replica` 触发 |
| **复制健康** | 近 12h 延迟峰值 | `max_over_time(mysql_slave_status_seconds_behind_master[12h:1m])` | **P0**：> 300s<br>**P1**：> 30s |
| **复制健康** | 近 12h 延迟毛刺频次 | `count_over_time((mysql_slave_status_seconds_behind_master > 10)[12h:1m])` | **P1**：> 10 次（抓频繁抖动但自动恢复的亚健康链路） |
| **复制健康** | 半同步退化为异步 | `mysql_global_status_rpl_semi_sync_master_status == 0` | **P0**：仅对 `semi_sync: true` 实例触发 |
| **InnoDB** | History List Length 峰值 | `max_over_time(mysql_info_schema_innodb_metrics_transaction_trx_rseg_history_len[12h:1m])` | **P0**：> 500,000<br>**P1**：> 100,000（Purge 滞后预警） |
| **InnoDB** | 近 12h 行锁等待增量 | `increase(mysql_global_status_innodb_row_lock_waits[12h])` | **P1**：> 1,000 次（按业务分级调整） |
| **InnoDB** | 近 12h Buffer Pool 命中率 | `100 * (1 - increase(mysql_global_status_innodb_buffer_pool_reads[12h]) / clamp_min(increase(mysql_global_status_innodb_buffer_pool_read_requests[12h]), 1))` | **P1**：< 98%（附加条件：`read_requests` 12h 增量 > 10,000 过滤空库） |
| **慢查询趋势** | 近 12h 慢查询环比突增 | `increase(mysql_global_status_slow_queries[12h]) / clamp_min(increase(mysql_global_status_slow_queries[12h] offset 24h), 10)` | **P1**：12h 增量 > 500 且较昨日翻倍（触发报告中附 QAN 排查入口） |
| **主机资源** | 近 12h CPU / IO 峰值 | `max_over_time((100 - avg by (instance) (rate(node_cpu_seconds_total{mode="idle"}[5m])) * 100)[12h:1m])` 与 `max_over_time((rate(node_disk_io_time_seconds_total[5m]) * 100)[12h:1m])` | **P1**：CPU > 90% 或 IO Util > 85% |

---

## 4. 通道 B：最小权限、MySQL 5.7 安全的只读直连检查

通道 B 只补充 Prometheus 拿不到、但每天两次必须核查的 4 项轻量检查，**绝不扫描业务表，绝不全扫 `information_schema.TABLES`**。

### 4.1 安全收权方案（禁止 `SELECT ON *.*`）

在目标 MySQL 上创建专用巡检账号，限制来源为巡检机固定 IP 与最大连接数：

```sql
CREATE USER 'db_inspect'@'10.x.x.x' IDENTIFIED BY 'StrongUniquePassword!'
  WITH MAX_USER_CONNECTIONS 3;

-- 仅授予进程查看与复制状态查看权限，完全无法读取任何业务表数据
GRANT PROCESS, REPLICATION CLIENT ON *.* TO 'db_inspect'@'10.x.x.x';
```

> [!CAUTION]
> **为什么去掉了原方案里的 `SELECT ON *.*`？**
> 下面 4 项检查（`SHOW GLOBAL VARIABLES`、`information_schema.INNODB_TRX`、`information_schema.PROCESSLIST`、`SHOW SLAVE/REPLICA STATUS`）仅需 `PROCESS` + `REPLICATION CLIENT` 即可全部执行。去掉 `SELECT ON *.*` 后，即便巡检机凭据意外泄露，攻击者也**无法拖取任何一行生产业务数据**。

### 4.2 通道 B 的 4 项轻量只读 SQL 检查

| 检查项 | 执行逻辑（纯内存表/状态命令，毫秒级） | 5.7 / 8.0 / 8.4 兼容与避坑要点 |
| :--- | :--- | :--- |
| **1. 角色与拓扑漂移校验** | `SELECT VERSION(), @@read_only, @@super_read_only;` | 防止发生过主从切换（MHA/Orchestrator）但资产清单未更新：期望 `primary` 却 `read_only=1` 报 **P0**；期望 `replica` 却 `read_only=0` 且无豁免报 **P1**。 |
| **2. 关键参数基线与昨日 Diff** | `SHOW GLOBAL VARIABLES WHERE Variable_name IN ('read_only','super_read_only','sync_binlog','innodb_flush_log_at_trx_commit','binlog_format','gtid_mode','enforce_gtid_consistency','max_connections','long_query_time','innodb_lock_wait_timeout','transaction_isolation','tx_isolation');` | 同时兼容 5.7 的 `tx_isolation` 与 8.0+ 的 `transaction_isolation`。既比对 `baseline_vars.yaml`，也与运维库中**上一次快照做 Diff**，精准抓出“昨天谁临时改了参数没改回来”。 |
| **3. 长事务明细定位** | 查询 `information_schema.INNODB_TRX` 关联 `information_schema.PROCESSLIST`，筛选持续 > 600s 的事务 | 返回 `trx_id`、持续秒数、`trx_rows_locked`、`trx_rows_modified`、来源 `HOST/USER/DB` 及 `LEFT(INFO, 200)`。纯内存结构，对 5.7 几乎零开销。 |
| **4. 复制具体报错文本** | 仅对 `role: replica` 执行（或仅当通道 A 发现复制异常/延迟时按需触发） | 根据 `VERSION()` 自动路由：5.7 / 8.0.21- 用 `SHOW SLAVE STATUS`，8.0.22+ / 8.4 用 `SHOW REPLICA STATUS`，提取 `Last_IO_Error`、`Last_SQL_Error` 和 GTID 执行状态，补足 Prometheus 看不到报错文本的盲区。 |

> [!WARNING]
> **关于 MySQL 5.7 自增主键水位检查的特别处理**：
> 一期每日两次巡检中**刻意不纳入** `information_schema.TABLES/COLUMNS` 扫描，避免在表数量多的 5.7 主库上引发 `.frm` 文件打开风暴和 `table_open_cache` 抖动。后续如需覆盖自增主键溢出风险，应作为**每周一次的独立离线任务**，仅在业务低峰连接从库执行（且单实例表数量超 2,000 张时自动跳过或单独批处理）。

---

## 5. 运维元数据库表结构（内部 MySQL）

在现有内部运维 MySQL 中新建 `db_inspector` 库，只需 3 张表即可支撑历史追溯、参数 Diff、重复问题统计和 Grafana 趋势大盘：

```sql
CREATE DATABASE IF NOT EXISTS db_inspector DEFAULT CHARSET=utf8mb4;
USE db_inspector;

-- 1. 巡检批次总览表
CREATE TABLE inspect_runs (
  run_id            VARCHAR(32)  NOT NULL PRIMARY KEY COMMENT '如 20261230_0900',
  started_at        DATETIME     NOT NULL,
  finished_at       DATETIME     DEFAULT NULL,
  total_instances   INT          NOT NULL DEFAULT 0,
  healthy_count     INT          NOT NULL DEFAULT 0,
  p0_count          INT          NOT NULL DEFAULT 0,
  p1_count          INT          NOT NULL DEFAULT 0,
  missing_mon_count INT          NOT NULL DEFAULT 0,
  report_url        VARCHAR(512) DEFAULT NULL,
  status            VARCHAR(16)  NOT NULL DEFAULT 'RUNNING' COMMENT 'RUNNING/SUCCESS/FAILED',
  KEY idx_started_at (started_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 2. 结构化异常明细表（方便统计“同一 P1 连续出现 N 天未处理”及接 Grafana）
CREATE TABLE inspect_findings (
  id           BIGINT       NOT NULL AUTO_INCREMENT PRIMARY KEY,
  run_id       VARCHAR(32)  NOT NULL,
  instance_id  VARCHAR(128) NOT NULL,
  engine       VARCHAR(32)  NOT NULL DEFAULT 'mysql',
  biz          VARCHAR(64)  DEFAULT '',
  severity     VARCHAR(8)   NOT NULL COMMENT 'P0 / P1 / INFO',
  category     VARCHAR(32)  NOT NULL COMMENT 'disk / repl / conn / innodb / slow / param / trx / meta',
  rule_name    VARCHAR(64)  NOT NULL,
  summary      VARCHAR(512) NOT NULL,
  metric_val   DOUBLE       DEFAULT NULL,
  silenced     TINYINT(1)   NOT NULL DEFAULT 0,
  created_at   DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP,
  KEY idx_run_sev (run_id, severity),
  KEY idx_inst_rule (instance_id, rule_name, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 3. 关键参数快照表（用于每次与上次运行做精确 Diff）
CREATE TABLE inspect_param_snapshots (
  id           BIGINT       NOT NULL AUTO_INCREMENT PRIMARY KEY,
  run_id       VARCHAR(32)  NOT NULL,
  instance_id  VARCHAR(128) NOT NULL,
  params_hash  CHAR(64)     NOT NULL COMMENT '排序后 JSON 的 SHA256，hash 相同直接跳过 diff',
  params_json  JSON         NOT NULL,
  collected_at DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP,
  UNIQUE KEY uk_inst_run (instance_id, run_id),
  KEY idx_inst_time (instance_id, collected_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
```

---

## 6. 项目代码骨架与运行闭环

### 6.1 推荐目录结构（极简依赖：`PyYAML`、`PyMySQL`、`requests`、`Jinja2`）

```text
db-inspector/
├── config/
│   ├── instances.yaml          # 实例资产清单
│   ├── sync_links.yaml         # 同步链路拓扑（预留 OGG/Drainer/DTS）
│   ├── rules.yaml              # PromQL 模板、P0/P1 阈值与全局开关
│   └── baseline_vars.yaml      # MySQL 5.7/8.0 关键参数基线
├── collectors/
│   ├── base.py                 # 抽象接口: BaseCollector.collect(context) -> list[Finding]
│   ├── prom_mysql.py           # 通道 A: 批量查现有 Prometheus (mysqld + node exporter)
│   └── direct_mysql.py         # 通道 B: 并发线程池只读直连（超时/异常单点隔离）
├── core/
│   ├── models.py               # Instance / SyncLink / Finding 数据类
│   ├── store.py                # 运维 MySQL 读写与参数 Diff 逻辑
│   ├── evaluator.py            # 豁免白名单过滤（含过期提醒）、异常收敛汇总
│   ├── reporter.py             # 生成 HTML 归档 + 群聊 Markdown 摘要 + PMM QAN 跳转链接
│   └── heartbeat.py            # 写入巡检自监控心跳指标 (.prom textfile / Pushgateway)
├── templates/
│   └── report.html.j2          # 完整巡检报告 HTML 模板
├── inspect_run.py              # CLI 入口: --dry-run / --biz / --only-id / --skip-direct
└── requirements.txt
```

### 6.2 群聊收敛报告样板（5 分钟复核体验）

```markdown
### MySQL 每日巡检摘要（2026-12-30 09:00）
- **总览**：纳管 `218` | 正常 `211` | **P0 异常 `1`** | **P1 风险 `6`** | 资产对账异常 `2`
- **完整 HTML 报告**：http://db-ops.internal/reports/2026-12/mysql_20261230_0900.html

#### 🔴 P0 异常（需立即核查）
| 实例 | 业务 | 类别 | 详情 |
| :--- | :--- | :--- | :--- |
| `pay-mysql-02-r1` | pay | 角色漂移 | 清单为 `replica`，但 `read_only=0` 且无主从进程，疑似发生过切换未更新清单 |

#### 🟡 P1 亚健康与趋势风险（已收敛）
| 实例 | 业务 | 类别 | 详情 |
| :--- | :--- | :--- | :--- |
| `order-mysql-01-m` | order | 磁盘预测 | `/data` 当前 66%，按近 7 天趋势预计 **5.8 天**耗尽 |
| `crm-mysql-04-m` | crm | 慢查询突增 | 近 12h 新增 **2,840** 条（较昨日 3.4x）`[接入PMM后此处自动附QAN链接]` |
| `user-mysql-03-m` | user | 参数漂移 | `sync_binlog`: `1` -> `0`（较昨日 17:00 变更） |
| `erp-mysql-01-m` | erp | Purge滞后 | 近 12h HLL 峰值 **245,000**；当前存在持续 1,380s 长事务 (trx_rows_locked=42) |
| `bi-mysql-02-r1` | bi | 复制毛刺 | 近 12h 延迟峰值 48s，超 10s 毛刺出现 14 次（当前已恢复） |

#### 🔍 资产与监控对账
- **漏加监控（YAML 有、Prometheus 无）**：`wms-mysql-05-r1`
- **幽灵实例（Prometheus 有、YAML 无）**：`10.10.8.99:9104`（请确认是否已下线）
```

### 6.3 定时调度与“死信兜底”自监控

1. **Cron 调度（配 `flock` 防重入）**：
   ```cron
   0 9,17 * * * /usr/bin/flock -n /tmp/db_inspect.lock /opt/db-inspector/.venv/bin/python /opt/db-inspector/inspect_run.py >> /var/log/db-inspector.log 2>&1
   ```
2. **巡检自身心跳指标**（写入巡检机 `node_exporter` 的 `--collector.textfile.directory`）：
   ```text
   # /var/lib/node_exporter/textfile_collector/db_inspector.prom
   db_inspector_last_success_timestamp{engine="mysql"} 1798621218
   db_inspector_last_run_duration_seconds{engine="mysql"} 14.2
   db_inspector_last_p0_count{engine="mysql"} 1
   ```
3. **Prometheus Alertmanager 兜底告警规则**：
   ```yaml
   - alert: DBInspectorMissedRun
     expr: time() - db_inspector_last_success_timestamp{engine="mysql"} > 50400  # 超过 14 小时未成功跑完
     for: 5m
     labels:
       severity: warning
     annotations:
       summary: "MySQL 每日定时巡检任务超时未执行，请检查巡检机或脚本日志"
   ```

---

## 7. 两周落地与后续演进路线

| 阶段 | 时间 | 核心动作 | 验收标准 |
| :--- | :--- | :--- | :--- |
| **Step 1：小范围试点** | 第 1 周前 3 天 | 挑选 15～20 套典型库（含 5.7/8.0、主/从、高并发库）录入 `instances.yaml`；部署 `db-inspector` 与运维 MySQL 表结构；验证全部 14 条 PromQL 在现有 Prometheus 上的准确返回。 | `--dry-run` 跑通，耗时 < 10 秒，无误报，验证通道 B 账号无法 `SELECT` 任意业务表。 |
| **Step 2：阈值校准** | 第 1 周后 2 天 | 连续观察 4 次干跑结果，针对高噪声指标（如慢查询基数、HLL 阈值、测试库白名单）微调 `rules.yaml` 与 `silences`。 | 报告信噪比高，DBA 5 分钟内可复核完毕。 |
| **Step 3：IDC 全量上线** | 第 2 周 | 将剩余 IDC MySQL 分 2 批导入 `instances.yaml`；上线内网 Nginx HTML 报告托管、群聊推送与死信兜底告警。 | 彻底替代 MySQL 人工日常巡检；对账揪出所有漏监控/幽灵实例。 |
| **Step 4：按需叠装 PMM 3（QAN）** | 第 3～4 周（并行） | 仅将慢查询突增高频的 Top 20～30 套核心 MySQL 接入 PMM 3 跑 QAN（5.7 未开 `perfschema` 的库用 `slowlog` 且设 `long_query_time=0.5~1`，严禁 `0`），在 `instances.yaml` 回填 `pmm_service_name` 激活报告直达链接。 | 实现“现有 Prometheus 发现异常 → 一键跳 PMM 看具体慢 SQL”的闭环。 |
| **Step 5：二期异构扩展** | 稳定运行后 | 保持 `core/` 与报表框架不变，依次追加 `collectors/tidb_prom.py`、`collectors/oracle_prom.py`、`collectors/ogg_api.py`、`collectors/dts_openapi.py` 并填充 `sync_links.yaml`。 | 统一平台纳管全部异构库与同步链路。 |
