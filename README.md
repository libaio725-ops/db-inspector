# db-inspector

面向大规模异构数据库集群（MySQL、TiDB、Oracle、云上 RDS）及同步链路（主从复制、TiDB Drainer、OGG、云上 DTS）的**每日自动化巡检平台**。

核心理念：**实时告警抓“症状”，定时巡检抓“病因、趋势与盲区”**；坚持“能查监控就不连库、异常收敛不刷屏、资产清单唯一驱动”。

## 文档索引

- 📐 [一期架构设计方案（MySQL MVP · 复用现有 Prometheus）](docs/design/v1-mysql-mvp.md)

## 核心设计特点

1. **复用现有监控底座，避免重复建设**：一期通道 A（~85%）直接批量调用现有 Prometheus（`mysqld_exporter` + `node_exporter`）Instant Query，零 Agent 改造；PMM 3 按需作为核心库 QAN 诊断工具解耦接入。
2. **最小权限与 MySQL 5.7 生产安全保护**：通道 B 只读直连仅需 `PROCESS` + `REPLICATION CLIENT`（严禁 `SELECT ON *.*`），且避免在 5.7 高占比环境高频扫描 `information_schema.TABLES`。
3. **面向二期异构扩展的数据模型**：从第一天起拆分 `instances.yaml` 与 `sync_links.yaml`，平滑兼容后续跨引擎同步链路（Drainer / OGG / DTS）。
4. **可追溯、可观测的运维闭环**：历史快照与参数 Diff 落入内部运维 MySQL；群聊仅推 P0/P1 收敛摘要与内网 HTML 完整报告链接；内置巡检死信探活指标防漏跑。

## 迭代路线

- [x] **Phase 0**：架构评审与一期 MVP 设计定稿（[设计文档](docs/design/v1-mysql-mvp.md)）
- [ ] **Phase 1**：MySQL 每日巡检 MVP 代码落地（Prometheus 批量采集 + 只读轻量直连 + 运维 MySQL 基线 + 群推送与 HTML 归档）
- [ ] **Phase 2**：核心 MySQL 按需接入 PMM 3（QAN）并与巡检报告联动
- [ ] **Phase 3**：扩展 TiDB / Oracle / 云上 RDS 与 Drainer / OGG / DTS 同步链路插件
