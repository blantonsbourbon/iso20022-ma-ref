# 01. 端到端清算流程与 MarketAdapter 分层架构

## 一、架构模式概述

在跨境或跨系统银行间资金与债券清算架构中，常见分层模式是 **Core Settlement + Local Market Adapter**：

- **核心结算层**：由证券结算核心（`Securities Settlement Core`）、现金结算核心（`Cash Settlement Core`）与统一消息网关（`ISO 20022 Gateway`）组成，使用标准 ISO 20022 报文交互，下游对接总账系统（`General Ledger`）与对账引擎（`Reconciliation Engine`）。
- **本地市场适配层（`MarketAdapter`）**：将中国境内特有的 `CNAPS (HVPS/SAPS)` 定长报文信封、12 位联行号映射与双边回执撮合封装在独立适配服务中，避免污染上游核心系统。

---

## 二、端到端清算链路

> **核心原则**：结算核心与 `MarketAdapter` **本身不直接划转央行头寸**，真实资金扣款与入账发生在外部 `CNAPS (HVPS)` 及债券托管结算机构（`CCDC/SHCH`）；匹配确认后由核心系统向总账推送会计分录（`Journal Booking`）。

```mermaid
flowchart LR
    subgraph Stage1["1. 指令生成与入站路由"]
        CFETS["银行间成交前台<br/>(Bond / Repo / MM)"] --> SEC["Securities Settlement Core<br/>生成证券结算指令"]
        CFETS --> CASH["Cash Settlement Core<br/>生成资金结算指令"]
        SEC --> GW["ISO 20022 Gateway<br/>合规校验与路由"]
        CASH --> GW
    end

    subgraph Stage2["2. 适配转换与外部清算"]
        GW -->|"sese.023 / camt.057"| MA_MATCH["MarketAdapter<br/>双边挂单与策略撮合"]
        GW -->|"付款 pacs.008 / pacs.009"| MA_OUT["MarketAdapter<br/>往账转换与行号映射"]
        MA_OUT -->|"hvps.111 / hvps.112"| CNAPS["外部 CNAPS (HVPS)<br/>实时全额清算"]
        CSD["CCDC / SHCH<br/>债券托管与 DVP 清算"] <-->|"DVP 券款联动"| CNAPS
    end

    subgraph Stage3["3. 回执撮合与账务确认"]
        CNAPS -->|"DVP: hvps.141<br/>付款回执: saps.604<br/>来账: hvps.112"| MA_MATCH
        MA_MATCH -->|"回传标准 ISO 20022<br/>sese.025 / pacs.002 / camt.059"| CORE_DONE["Core 终态确认"]
        CORE_DONE -->|"Journal Booking"| GL["General Ledger (总账)"]
        GL --> RECON["Reconciliation Engine<br/>(总账 vs 托管所对账)"]
    end
```

### 核心职责边界

| 阶段 | 职责说明 |
| :--- | :--- |
| **1. 指令生成与路由** | 依据交易成交结果生成待结算指令（`SettlementInstruction`），确定收/付方向并经由 ISO 20022 网关下发 |
| **2. 报文转换与外部清算** | 付款类报文转换为 CNAPS 定长信封 + XML（`hvps.111/112`）并经由 Outbox 可靠外发；收款预通知与 DVP 指令落表挂单等待外部回执 |
| **3. 回执撮合与账务确认** | 消费外部 CNAPS 通知与清算回执（`hvps.141 / saps.604 / hvps.112`），按策略完成 1:1 自动撮合或 N:M 人工撮合，回发标准 ISO 20022 确认报文并触发总账记账 |

---

## 三、典型双向报文场景

| 业务场景 | 报文链路 | 对应业务 | 核心动作与风控要点 |
| :--- | :--- | :--- | :--- |
| **证券 DVP 确认** | `sese.023` ↔ `hvps.141` → `sese.025` | 债券/回购 DVP 交收 | 内部证券指令匹配外部 DVP 资金清算通知，回发 `sese.025` 交收确认 |
| **同业资金往账** | `pacs.009/008` → `hvps.112/111` | 纯资金/货币市场付款 | 转换并固化下游 `cnaps_mesg_id`，状态置 `OUTBOX_PENDING → DISPATCHED` |
| **往账清算回执** | `saps.604` ↔ `pacs.009` → `pacs.002` | 付款清算结果回执 | 依 `cnaps_mesg_id` 精确匹配原付款指令，回发 `pacs.002 (ACSC / RJCT)` |
| **收款预通知挂单** | `camt.057`（Unmatched） | 预期来账预通知 | 提前落 `SettlementInstruction(OPEN)` 等待对手方汇款，尚未动账 |
| **收款来账确认** | `hvps.112` ↔ `camt.057` → `camt.059` | 同业来账入账确认 | 按收付款联行号识别来账方向，匹配原 `camt.057`，回发 `camt.059 (RCVD)` |

---

## 四、`MarketAdapter` 技术分层设计

- **参考技术栈**：Java 21 / Spring Boot 3.x / Kafka / PostgreSQL / Spring Scheduler。
- **双边对称数据模型**：无论内部还是外部消息，均先落原始入站表（`InternalIncomingMessage` / `ExternalIncomingMessage`），解析生成标准化待结算记录（`SettlementInstruction` / `ExternalNotice`），通过独立关联表 `SettlementMatch` 支持 1:1 自动撮合与 N:M 人工撮合。
- **核心设计模式**：策略模式（`MatchStrategy`，谁后到谁触发）、回执构造器（`FeedbackMessageBuilder`）、协议适配器（`MessageAdapter`）、编程式短事务（`TransactionOperations`）+ **Transactional Outbox** 异步可靠投递。
