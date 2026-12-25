# 02. 清算适配层可靠性架构与反模式治理

本文档梳理构建 `ISO 20022 ↔ CNAPS MarketAdapter` 时最常见的分布式一致性反模式，并给出可直接落地的可靠性改造与风控方案。

---

## 一、推荐处理链路（异常三分法 + 短事务 + Outbox 中继）

针对常见实现中“入站落库在事务外、报文渲染在事务内、提交后发 Kafka 失败吞异常直接 Ack”的隐患，推荐目标链路如下：

```mermaid
flowchart TB
    subgraph PreTX["1. 事务外无锁预处理"]
        IN["Inbound Kafka Topics"] --> PARSE["byte[] 切分定长信封 + 防 XXE/XSD 解析<br/>hvps.112 按收付款行号识别方向"]
        PARSE --> Q_PARSE{"结构可解析且<br/>能提取单号?"}
        Q_PARSE -->|"否 (格式毒丸)"| DLQ["落异常表 / Inbound DLQ + 告警<br/>直接 Ack (防阻塞分区)"]
        Q_PARSE -->|"是"| ENRICH["查联行号映射表<br/>执行业务规则校验与模板转换"]
    end

    subgraph ShortTX["2. PostgreSQL 单一短事务（自动消费与人工运维互斥）"]
        ENRICH --> Q_VALID{"业务校验通过?"}

        Q_VALID -->|"否 (确定性拒绝)"| TX_RJCT["独立拒绝短事务:<br/>落 Incoming(REJECTED) + Instruction(REJECTED)<br/>写 FeedbackOutbox(pacs.002 RJCT)<br/>Commit → 手动 Ack"]

        Q_VALID -->|"是"| TX_OK["正常短事务 (瞬态 DB 异常则回滚不 Ack):<br/>1. Incoming (source, message_id) 唯一索引幂等<br/>2. 匹配键 pg_advisory_xact_lock + @Version<br/>3. 状态流转 (付款置 OUTBOX_PENDING;<br/>   多候选置 AMBIGUOUS) + 预固化 cnaps_mesg_id 写 Outbox<br/>Commit → 手动 Ack"]

        OPS["运维管理接口<br/>(Maker-Checker 双人复核)"] -->|"按 ID 排序 FOR UPDATE 行锁<br/>+ 同事务写 FeedbackOutbox + 审计表"| TX_OK
    end

    subgraph Relay["3. 零额外 CDC 依赖的 At-Least-Once 租约外发"]
        TX_OK -.-> OUTBOX["Outbox 定时中继<br/>FOR UPDATE SKIP LOCKED + locked_until 轻量租约"]
        TX_RJCT -.-> OUTBOX
        OUTBOX -->|"携带预固化 cnaps_mesg_id 同步发 Kafka<br/>(宕机重投由下游按同号去重)"| TOPICS["按目标拆分出站 Topic:<br/>cnaps-outgoing / sec-feedback / cash-feedback"]
        OUTBOX -.->|"超重试阈值"| ALERT["置 FAILED + 切日前告警 + 人工原号重放"]
    end
```

---

## 二、核心可靠性与风控清单

### 高优先级（P0）— 资金安全与一致性红线

| 编号 | 常见反模式 | 生产风险 | 推荐落地模式 |
| :--- | :--- | :--- | :--- |
| **P0-1** | 提交 DB 事务后直接发 Kafka，异常被捕获吞掉并提交 offset | 网络抖动或进程重启导致付款指令或确认回执**永久静默丢失**，引发资金违约或总账漏记 | 改为同 DB 事务落 `Outbox(PENDING)` + 定时中继（`FOR UPDATE SKIP LOCKED` + `locked_until`）指数退避重试，超阈值转 `FAILED` 告警 |
| **P0-2** | 付款链路缺少数据库唯一约束，且重试时重新生成 CNAPS `MsgId` | Kafka 重平衡/重启重复消费导致**重复打款**；未固化 `cnaps_mesg_id` 导致后续 `saps.604` 无法精确匹配 | 入站表、指令表、出站表全链路加 DB 唯一索引；首次入库即固化 `cnaps_mesg_id` 与 XML 报文体，保证崩溃重投字节一致、下游按号去重 |
| **P0-3** | 双边并发到达引发“十字交叉漏配”或“重复匹配” | PostgreSQL 默认 `Read Committed` 下双边同毫秒插入 `OPEN` 互相查不到导致滞留；无锁并发查到同一记录会重复匹配 | 按业务匹配键加 `pg_advisory_xact_lock` + `@Version` 乐观锁；运维接口按 ID 排序加 `FOR UPDATE` 行锁；补定时 **Re-match 兜底任务** |
| **P0-4** | 回执构造缺少外部清算上下文，或校验失败无拒绝通知 | 生成 `sese.025 / pacs.002 / camt.059` 时缺少外部流水号、清算时间与拒付码；业务校验失败静默卡单 | 回执构造同时传入内部指令与关联的外部清算通知集合；业务校验失败走独立短事务落 `REJECTED` 并回发 `pacs.002 (RJCT)` |

### 进阶风控（P1）— 状态隔离、异常闭环与合规

1. **拆分付款在途状态机（禁止与未动账挂单混用 `OPEN`）**：
   - 付款指令（`pacs.009 → hvps.112`）发出后不能与未到账收款预通知（`camt.057`）共用 `OPEN`，否则人工误撤单会导致“人行已扣款、内部已取消”的账实不符。
   - 显式定义状态迁移：`OPEN`（未动账等待） / `OUTBOX_PENDING` → `DISPATCHED`（已外发待回执） → `SETTLED / REJECTED / CANCELLED / AMBIGUOUS`，严格禁止对 `OUTBOX_PENDING / DISPATCHED` 执行本地撤单。
2. **多候选消歧与异常业务流**：
   - 同日、同对手方、同金额多笔并行交易命中多条候选时，严禁盲取第一条，应置为 `AMBIGUOUS` 挂起人工核对消歧。
   - 完整覆盖外部拒付/退汇、上游撤单（含撤单先于原单到达的墓碑记录）、未预通知意外来账（Unsolicited Credit）挂账处理。
3. **人工运维闭环与 Maker-Checker**：
   - 人工撮合（支持 1:1 与 N:M 拆单）、强制结算与未动账撤单需闭环管理；人工撮合与强结必须在同事务内写入 `FeedbackOutbox` 通知下游记账；高危状态变更接入 **Maker-Checker 双人复核** 与不可篡改审计日志。
4. **切日监控与监管留存归档**：
   - 清算报文属金融监管留存数据，不宜做简单短期物理删除；推荐 PostgreSQL 按清算日范围分区冷热归档（归档作业跳过 `OPEN / DISPATCHED / AMBIGUOUS / FAILED` 等非终态）。
   - 增加 **CNAPS HVPS 切日（17:00 CST）前未匹配滞留告警** 与日终三方流水对账。

---

## 三、协议与工程实现要点

- **跨通道无序处理**：外部 CNAPS 来账（`hvps.112`）与 DVP 通知（`hvps.141`）通常不携带内部交易号且跨 Topic 投递，**不能依赖 Kafka 分区保证跨通道顺序**——仅对出站及同源内部指令按业务键分区保序，跨通道并发统一依赖数据库匹配键锁与对称状态机解决。
- **协议与时区安全**：
  - CNAPS 报文头时间戳显式使用 `ZoneId.of("Asia/Shanghai")`，避免容器默认 UTC 时区引发凌晨跨日错位；
  - 定长信封头 + XML 正文严格按 `byte[]`（UTF-8）切分与补齐，避免多字节中文字符导致长度偏移；
  - XML 解析强制禁用 XXE（`FEATURE_SECURE_PROCESSING`）并启用 XSD 校验；
  - 出站 Topic 按目标系统拆分（`cnaps-outgoing`、`sec-feedback`、`cash-feedback`），避免单一下游积压引发背压串扰。
