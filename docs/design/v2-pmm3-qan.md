# Phase 2 设计方案：核心 MySQL 按需接入 PMM 3（QAN）

> [!IMPORTANT]
> **架构定位**：延续 Phase 1 “巡检底座与 QAN 解耦” 原则。现有 Prometheus 继续负责全量指标巡检，**PMM 3 仅作为核心库的 QAN（Query Analytics）诊断侧边能力按需接入**。当 PMM 3 不可达时，巡检自动优雅降级，不阻断主流程。

---

## 1. 总体数据流

```mermaid
flowchart LR
    A["db-inspector 巡检引擎"] --> B["通道 A: Prometheus"]
    A --> C["通道 B: 只读 SQL 直连"]
    A --> D["PMM 3 Client (按需)"]
    D -->|"1. 服务清单对账"| E["PMM 3 Server GET /v1/inventory/services"]
    D -->|"2. Top 慢 SQL 指纹"| F["PMM 3 QAN POST /v1/qan/metrics:getReport"]
    C -->|"long_query_time 参数快照"| G["MySQL 5.7 安全护栏校验"]
    B & C & D & G --> H["HTML 报告 + 群聊摘要 (精确毫秒级 QAN 深链)"]
```

## 2. 四项核心能力

1. **PMM 服务注册对账 (`pmm_service_unregistered`)**
   - 对 `instances.yaml` 中已填写 `pmm_service_name` 的实例，调用 PMM 3 Inventory API 获取已纳管 MySQL 服务清单。
   - 若清单声明了 `pmm_service_name` 但 PMM 3 中不存在对应服务，输出 `P1`（类别 `meta`）提醒补接或修正命名。

2. **MySQL 5.7/8.0 QAN 采集安全护栏 (`pmm_unsafe_long_query_time`)**
   - 对于已接入 PMM 3 的核心库，基于通道 B 拉取的参数快照检查 `long_query_time`：
     - 任意版本 `long_query_time == 0` -> **P1**（严禁为 0，防高并发 `slowlog` 写盘/锁竞争风暴）。
     - MySQL `5.7` 且 `long_query_time < 0.1` -> **P1**（建议设为 `0.5~1.0`）。

3. **慢查询 Top N SQL 指纹富化 (`qan_top_queries`)**
   - 当某实例触发 `slow_query_spike`（或配置 `pmm.always_enrich_qan: true`）且已填 `pmm_service_name` 时，按本次巡检时间窗调用 PMM 3 QAN API 拉取 Top N（默认 `3`）慢 SQL 指纹：
     - 字段：`query_id`、`fingerprint`、`num_queries`、`query_time_sum`、`query_time_avg`。
   - 群聊摘要附带精确历史时间窗深链（`from=<start_ms>&to=<end_ms>&var-service_name=<svc>`），HTML 完整报告内嵌可展开的 **PMM 3 QAN Top 慢 SQL 指纹** 子表（严格 HTML 自动转义防 XSS）。

4. **优雅降级 (`pmm_api_unreachable`)**
   - PMM 3 请求统一短超时（默认 `5s`），若网络/证书/认证异常，仅记录一条 `INFO`/`P1` 提示，不阻断 Prometheus 与直连巡检落库。

## 3. 配置项 (`settings.yaml`)

```yaml
pmm:
  enabled: false
  base_url: "${PMM_BASE_URL:-https://pmm.internal}"
  auth_mode: "basic"                  # basic | bearer
  user: "${PMM_USER:-admin}"
  password_ref: "env:PMM_PASSWORD"
  token_ref: "env:PMM_API_TOKEN"
  verify_tls: false
  timeout_sec: 5
  lookback_hours: 12
  top_n_queries: 3
  always_enrich_qan: false
```

## 4. MySQL 5.7 接入 PMM 3 规范

- 未开启 `performance_schema` 的 5.7 实例使用 `--query-source=slowlog`，并保证 `long_query_time` 为 `0.5 ~ 1.0`（严禁 `0`）。
- MySQL 8.0 / 8.4 核心库推荐 `--query-source=perfschema`。
