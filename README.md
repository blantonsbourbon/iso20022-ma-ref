# ISO 20022 ↔ CNAPS Market Adapter Reference (`iso20022-ma-ref`)

一套面向 **ISO 20022 ↔ CNAPS（中国现代化支付系统）本地市场适配层（Market Adapter）** 的参考架构文档、分布式清算可靠性工程实践与 Java 21 / Spring Boot 3 参考实现。

> **说明**：本仓库为公开技术参考项目，仅基于公开金融报文标准（ISO 20022 `pacs / camt / sese`、CNAPS `hvps / saps`、CFETS / CCDC / SHCH DVP 清算机制）与通用分布式系统工程实践编写，所有示例数据均为完全仿真构造。

---

## 核心架构速览

采用 **Core Settlement + Local Market Adapter** 分层模式：上游核心结算系统与消息网关统一收发标准 ISO 20022 报文，将境内支付系统特有的定长报文头、联行号映射与双边回执撮合完全隔离在本地 `MarketAdapter` 层。

```mermaid
flowchart LR
    subgraph Core["核心结算层 (ISO 20022)"]
        SEC["Securities Settlement Core<br/>(sese.023 / sese.025)"]
        CASH["Cash Settlement Core<br/>(pacs.008/009/002 · camt.057/059)"]
        GW["ISO 20022 Gateway"]
        SEC <--> GW
        CASH <--> GW
    end

    subgraph Local["本地适配层 (Java 21 / Spring Boot 3 / PG / Kafka)"]
        MA["MarketAdapter<br/>双向转换 · 并发撮合 · Transactional Outbox"]
        GW <-->|"ISO 20022 Kafka Topics"| MA
    end

    subgraph Market["外部市场基础设施"]
        CNAPS["CNAPS (HVPS / SAPS)<br/>hvps.111/112/141 · saps.604"]
        CSD["CCDC / SHCH<br/>债券/回购 DVP 托管结算"]
        MA <-->|"CNAPS Kafka Topics"| CNAPS
        CSD <-->|"DVP 券款联动"| CNAPS
    end

    subgraph Downstream["账务与对账"]
        GL["General Ledger (总账)"]
        RECON["Reconciliation Engine (对账)"]
        SEC -->|"Journal Booking"| GL
        GL --> RECON
        CSD -.-> RECON
    end
```

---

## 仓库目录

| 路径 | 内容说明 |
| :--- | :--- |
| [docs/01-business-and-architecture.md](docs/01-business-and-architecture.md) | 端到端清算流程、典型双向报文场景与 `MarketAdapter` 分层设计 |
| [docs/02-design-review-and-optimizations.md](docs/02-design-review-and-optimizations.md) | 分布式清算常见反模式、异常三分法、状态机防误撤单与跨通道并发锁方案 |
| [docs/03-outbox-and-crash-retry-playbook.md](docs/03-outbox-and-crash-retry-playbook.md) | Transactional Outbox 崩溃点推演、轻量租约模式与 Kafka/PG 重试实践 |
| [docs/04-iso20022-cnaps-glossary.md](docs/04-iso20022-cnaps-glossary.md) | ISO 20022（`pacs / camt / sese`）、CNAPS（`hvps / saps`）与清算工程术语速查 |
| [sql/V1__market_adapter_outbox_and_idempotency.sql](sql/V1__market_adapter_outbox_and_idempotency.sql) | PostgreSQL 核心建表 DDL（唯一索引硬幂等、固化 `cnaps_mesg_id`、`@Version` 与 Outbox 索引） |
| [src/main/java/io/github/iso20022/adapter/](src/main/java/io/github/iso20022/adapter/) | **纯资金往账（`pacs.009 → hvps.112`）** 完整参考实现（两阶段事务拆分、异常三分法、轻量租约 Outbox 中继、优雅停机） |
| [src/main/resources/application.yml](src/main/resources/application.yml) | Spring Boot 3 / Kafka `MANUAL_IMMEDIATE` / `acks=all` / Graceful Shutdown 推荐配置 |
| [demo/market-adapter-ops-demo.html](demo/market-adapter-ops-demo.html) | 离线单文件中文运维工作台 UI Demo（双栏 1:1 / N:M 撮合、双人复核、原号重放、XML/信封抽屉） |
| [demo/clearing-desk-demo.html](demo/clearing-desk-demo.html) | **英文高密度清算工作台 Demo**（默认上下全宽分栏+可拖拽分隔条、`OPEN/SETTLED/CANCELLED/CLOSED` 状态模型、两阶段 Index Keys / Secondary Fields 匹配分解、内外客制化字段对照、双边 Raw XML 并排高亮与审计日志） |

---

## 核心设计要点（TL;DR）

1. **短事务 + Transactional Outbox**：将 XML 解析、报文模板渲染与行号映射查询移出数据库事务；事务内原子写入 `IncomingMessage` + `SettlementInstruction` + `OutgoingMessage(PENDING)`，由独立定时中继（`FOR UPDATE SKIP LOCKED` + `locked_until` 轻量租约）异步外发，彻底杜绝提交后发 Kafka 失败导致的静默丢单。
2. **预固化 `CNAPS MsgId` 实现端到端防重付**：首次落库即生成并持久化下游 `cnaps_mesg_id` 与最终 XML 报文体；崩溃恢复或人工重放永远携带字节一致的原报文与原 `MsgId`，由下游网关/支付系统按 `MsgId` 幂等去重，同时为后续 `saps.604` 回执提供精确匹配键。
3. **异常三分法（不卡分区、不错失拒绝回执）**：
   - **格式毒丸**：隔离落异常表并告警，直接 Ack 跳过；
   - **确定性业务拒绝**（行号缺失/字段非法）：独立短事务写 `REJECTED` 与 `pacs.002 (RJCT)` FeedbackOutbox 后 Ack；
   - **瞬态基础设施故障**（DB 断连/锁超时）：事务回滚不 Ack，由 Kafka `DefaultErrorHandler` 退避重试或暂停容器。
4. **付款在途状态隔离**：付款指令显式拆分为 `OUTBOX_PENDING → DISPATCHED`，与未动账预通知 `OPEN` 严格隔离，严禁对已发往账执行本地撤单。
