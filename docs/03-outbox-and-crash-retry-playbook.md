# 03. Transactional Outbox、轻量租约与崩溃重试实践

## 一、Transactional Outbox 崩溃点推演

**核心认知**：Outbox 后台中继（Relay）本身也会随时崩溃。它的价值不是“永不崩溃”，而是保证**任意一毫秒崩溃后，待发消息不会凭空消失，且重启重发不会导致重复扣款**。

```mermaid
flowchart LR
    DB["1. DB 发件箱<br/>status = PENDING<br/>cnaps_mesg_id = PAY001 (已固化)"] -->|"原子认领<br/>locked_until = NOW + 30s"| SEND["2. 同步发往 Kafka<br/>(携带 PAY001)"]
    SEND -->|"Broker 落盘确认"| DONE["3. 短事务回写 DB<br/>Outbox = SENT<br/>Instruction = DISPATCHED"]

    C1["崩溃点 A: 认领后、发出前崩了"] -.->|"30s 租约自动过期<br/>重启/其他节点接管重发"| DB
    C2["崩溃点 B: 发进 Kafka 后、改 SENT 前崩了"] -.->|"30s 过期重发同一 PAY001<br/>下游网关/支付系统按 MsgId 去重"| SEND
```

1. **同一 DB 事务** → 保证“不漏记”（业务指令表与发件箱表同生共死）。
2. **后台扫表 + 轻量认领过期** → 保证“崩溃后可续传、绝不丢单”（At-Least-Once）。
3. **首次入库固化 `cnaps_mesg_id` 与 XML 报文体** → 保证“崩在最后 1 毫秒重发也不重复扣款”。

---

## 二、轻量单实例与多实例兼容设计

无需引入重型 CDC 组件，仅靠 PostgreSQL 原生能力即可同时兼容单实例轻量部署与多实例横向扩容：

| 维度 | 重型/集群方案 | 轻量租约方案（推荐） |
| :--- | :--- | :--- |
| **调度机制** | 外部分布式任务调度集群 | Spring 原生 `@Scheduled(fixedDelay = 200)` + 内存唤醒标志，零外部组件 |
| **状态机** | `PENDING → SENDING → SENT / FAILED` | 仅需 `PENDING → SENT / FAILED`，配合轻量 `locked_until` 租约字段 |
| **K8s 滚动发版重叠** | 依赖外部分布式锁 | K8s 默认 `RollingUpdate` 发版瞬间会存在新旧 2 个实例重叠窗口，通过 `FOR UPDATE SKIP LOCKED + locked_until` 一条 SQL 同时兼容单实例平滑发版与多实例扩容 |
| **并发与幂等** | 分布式锁 + DB 唯一索引 | 单实例内同样存在多线程消费与运维接口并发，**DB 唯一索引、`pg_advisory_xact_lock`、`@Version` 一项都不能省** |

---

## 三、崩溃与重试实战 Playbook（Java 21 / Spring Boot 3 / Kafka / PG）

### 1. 入站消费（Kafka → PostgreSQL）

- **异常严格三分法**：
  1. **格式毒丸**（XML 截断/无法提取 `MsgId`）：`ErrorHandlingDeserializer` 捕获，**零重试**，写异常表/`inbound-dlq` + 告警 + **Ack 跳过**。
  2. **确定性业务拒绝**（行号缺失/字段非法）：**零重试**，独立短事务写 `REJECTED` + `FeedbackOutbox(pacs.002 RJCT)`，**Commit 后 Ack**。
  3. **瞬态技术故障**（DB 抖动/死锁 `40P01`/锁超时）：回滚 + **不 Ack**，经 `DefaultErrorHandler` 指数退避重试（`1s → 2s → 4s → 8s`）。
- **DB 彻底宕机时严禁把正常付款扫进 DLQ**：瞬态重试耗尽后应**暂停消费容器并告警**，待 DB 恢复后自动续跑。
- **唯一键冲突 = 幂等成功**：配置 `AckMode.MANUAL_IMMEDIATE`，仅在 `TX Commit` 后 Ack；重启重拉触发 `DataIntegrityViolationException` 时记录日志并**正常返回让 Consumer Ack**。
- **防 Kafka Rebalance 风暴**：本地退避总时长远小于 `max.poll.interval.ms`（默认 5 分钟），并调小 `max.poll.records`（建议 `10~20`）。

### 2. 出站投递（Outbox → Kafka）

- **数据库驱动退避（`next_retry_at`），严禁 `Thread.sleep`**：单条失败仅推进自身 `next_retry_at = NOW() + min(2^retry 秒 + jitter, 60s)` 并跳过，消除队头阻塞，且重启不丢退避进度。
- **同步等待 Broker 确认**：Producer 配 `acks=all` + `enable.idempotence=true`，代码里 `kafkaTemplate.send(...).get(5, SECONDS)`，拿到 `RecordMetadata` 后才改 `SENT`。
- **逐条改 `SENT`，绝不用大事务包一批 Kafka 发送**：把“发出成功但改状态前崩溃”的窗口压缩到单条毫秒级。
- **运维安全重放接口**：`replayFailed(id)` 只允许重置 `status=PENDING, retry_count=0`，**严禁改动 `cnaps_mesg_id` 和 `payload`**。

### 3. 容器与运维加固（消灭 99%“半截崩溃”）

- **优雅停机（Graceful Shutdown）**：Spring Boot 开启 `server.shutdown=graceful` + `spring.lifecycle.timeout-per-shutdown-phase=30s`，K8s 配 `terminationGracePeriodSeconds: 45`，发版时把手里正在执行的 DB 事务和 `send().get()` 做完再退出。
- **K8s 探针防误杀**：`livenessProbe` 只检查 JVM 存活，**切勿绑定 Kafka/外部网关连通性**，避免外部抖动触发无限重启。
- **最灵敏的核心监控指标**：监控 `outbox_oldest_pending_age_seconds`（最老一条 `PENDING` 滞留秒数），比单纯看积压条数灵敏一个量级。
