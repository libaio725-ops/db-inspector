# Phase 3 设计方案：异构数据库与跨引擎同步链路扩展

> [!NOTE]
> Phase 3 基于 `BaseCollector` 与 `collectors/registry.py` 插件注册机制，在不重构核心调度、评估、存储与报表引擎的前提下，统一纳管 **TiDB、Oracle、云上 RDS** 以及 **MySQL 主从 / TiDB Drainer(TiCDC) / Oracle GoldenGate(OGG) / 云上 DTS** 同步链路。

---

## 1. 统一资产与链路模型

`Instance` 与 `SyncLink` 在原有字段基础上新增 `extra: dict[str, Any]`，保持对 Phase 1/2 YAML 资产清单 100% 向后兼容：

| 引擎 / 链路类型 | 通道 A（Prometheus / API） | 通道 B（最小权限只读直连） |
| :--- | :--- | :--- |
| **`mysql`** | `mysqld_exporter` + `node_exporter` | `PROCESS, REPLICATION CLIENT`（无 `SELECT ON *.*`） |
| **`tidb`** | `up`, `tidb_server_connections`, P99 延迟, `tidb_executor_expensive_query_total` | MySQL 协议 4000 端口：`tidb_mem_quota_query`, `tidb_gc_life_time`, `INFORMATION_SCHEMA.TIDB_TRX` |
| **`oracle`** | `oracledb_exporter`: `oracledb_up`, 表空间水位, `sessions`/`processes` 使用率 | `python-oracledb` Thin 模式（`CREATE SESSION, SELECT_CATALOG_ROLE`）：`V$INSTANCE`, `V$PARAMETER`, `V$TRANSACTION`, 表空间兜底 |
| **`rds_mysql`** | 云 RDS 指标（`rds_up`, CPU, 磁盘, 内存, IOPS；无需 `node_exporter`） | 复用 MySQL 只读检查，过滤云厂商内置账号（`rdsadmin`, `aliyun_root`, `aurora`） |
| **`mysql_repl`** | `mysql_slave_status_*` + `sync_links` 阈值覆盖 | `SHOW SLAVE/REPLICA STATUS` + 可选 `heartbeat_table` |
| **`drainer`** | Drainer / TiCDC Prometheus 指标 + HTTP `/status` 或 `/api/v2/changefeeds` | — |
| **`ogg`** | OGG Microservices REST API (`/services/v2/extracts`, `/replicats`) + `ogg_*` 指标 | 提取 `ABENDED/STOPPED` 与 `OGG-xxxxx`/`ORA-xxxxx` 报错 |
| **`dts`** | Cloud DTS Adapter HTTP API + `dts_delay_seconds` 指标 | 识别 `Failed`/`Suspended` 状态与延迟超限 |

## 2. 插件注册表

```text
collectors/registry.py
  ENGINE_COLLECTORS = {
    "mysql": [PromMySQLCollector, DirectMySQLCollector],
    "tidb": [TiDBCollector],
    "oracle": [OracleCollector],
    "rds_mysql": [RDSMySQLCollector],
  }
  SYNC_LINK_COLLECTOR = SyncLinksCollector  # drainer / ogg / dts
```

通过 `inspect_run.py --engine mysql,tidb,oracle,rds_mysql` 可按引擎局部或全量巡检。当资产仅含 `mysql` 时保持 `MySQL 每日巡检摘要` 标题；含多引擎时自动切换为 `异构数据库每日巡检摘要`。
