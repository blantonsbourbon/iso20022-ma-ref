# 04. ISO 20022、CNAPS 与清算工程术语速查表

## 一、ISO 20022 国际标准报文

命名规则为 **`四字母业务域.三位编号`**：

- **`pacs`（Payments Clearing and Settlement，支付清算与结算）**
  - `pacs.008`：客户贷记转账（对应中国 `hvps.111`）
  - `pacs.009`：金融机构间贷记转账（同业资金调拨/拆借付款，对应中国 `hvps.112`）
  - `pacs.002`：支付状态报告/回执（反馈 `ACSC` 成功或 `RJCT` 拒绝）
- **`camt`（Cash Management，现金管理）**
  - `camt.057`：收款预通知（提前告知应收来账，挂 `OPEN` 等待入账）
  - `camt.059`：收款预通知状态报告（来账匹配后回发 `RCVD` 确认收妥）
  - `camt.056`：支付撤单请求
- **`sese`（Securities Settlement，证券结算）**
  - `sese.023`：证券结算指令（债券/回购交收指令，等待外部 DVP 资金清算匹配）
  - `sese.025`：证券结算确认（匹配成功后回发交收确认报文，触发下游总账记账）
- **常用状态码与追踪标识**
  - `ACSC`（Accepted Settlement Completed）：已受理且清算完成
  - `RJCT`（Rejected）：已拒绝（校验不通过或外部退汇/拒付）
  - `RCVD`（Received）：来账已收妥确认
  - `BizMsgIdr` / `MsgId` / `InstrId` / `EndToEndId` / `TxId`：ISO 20022 标准业务头 ID、报文号、指令号、端到端交易号、交易号

---

## 二、中国 CNAPS 二代支付报文

- **`CNAPS`**（China National Advanced Payment System）：中国现代化支付系统，报文通常采用“定长字节头 + XML 正文”封装。
- **`HVPS`**（High Value Payment System，大额实时支付系统）：逐笔实时全额清算（RTGS），有每日切日截点（通常 17:00 CST）。
  - `hvps.111`：大额客户普通贷记（对应 `pacs.008`）
  - `hvps.112`：大额金融机构普通贷记（双向共用：往账对应 `pacs.009`，来账匹配 `camt.057`，须按收付款行号辨别方向）
  - `hvps.141`：大额即时转账 / 第三方特许参与者 DVP 资金清算通知（匹配 `sese.023`）
- **`SAPS`**（Settlement Account Processing System，清算账户管理系统）
  - `saps.604`：清算回执/通知报文（反馈此前发出的 `hvps.111/112` 清算成功或失败，匹配原付款指令并转回 `pacs.002`）
- **`Bank Code`（联行号 / 支付系统行号）**：12 位数字编码，标识中国境内银行机构网点（类比国际 `SWIFT BIC`）。

---

## 三、金融市场基础设施与业务概念

- **`CFETS`**：中国外汇交易中心（银行间债券、回购、拆借的成交前台）
- **`CCDC`（中债登） / `SHCH`（上清所）**：银行间债券中央证券托管结算机构
- **`DVP`（Delivery Versus Payment，券款对付）**：证券过户与资金清算同步原子完成，消除本金风险
- **`Repo`（回购）**：以债券为质押或买断进行的短期资金融通
- **`MM`（Money Market，货币市场）**：纯资金同业拆借业务（无券交割）
- **`STP`（Straight-Through Processing）**：直通式全自动处理

---

## 四、分布式清算工程术语

- **`Transactional Outbox`（事务性发件箱）**：业务改库与待发消息落表放同一 DB 事务，由独立后台任务扫描外发，防止提交后发 MQ 崩溃丢单。
- **`FOR UPDATE SKIP LOCKED` + `locked_until`**：PostgreSQL 行锁跳过已锁定记录，结合轻量过期时间防止多实例或滚动发版重叠期并发双发。
- **`pg_advisory_xact_lock`**：PostgreSQL 事务级建议锁（按匹配键哈希加锁、事务结束自动释放），防 `Read Committed` 下双边并发插入互相查不到的十字交叉漏配。
- **`@Version`（乐观锁）**：JPA 版本号并发控制，防同一条 `OPEN` 结算指令被两条外部流水重复匹配。
- **`DLQ`（Dead Letter Queue，死信队列）**：隔离无法解析或超重试阈值的毒丸报文，避免堵塞正常通道。
- **`Maker-Checker`（双人复核）**：高危运维操作（强结、撤单、重放）必须经发起人与复核人双人确认的合规风控机制。
- **`XXE` / `XSD`**：XML 外部实体注入漏洞（必须禁用）/ XML Schema 强格式校验。
