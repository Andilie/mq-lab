# Kafka API 白名单 v1（Gate 0 产出）

日期：2026-12-10　状态：**定稿，Gate 0 停止条件的判据**

> Gate 0 原文（`next-gen-mq-plan-v0.1.md` §3）：
> 产出「11 个 API 白名单」，停止条件是「11 个 API 跑不通 `kafka-console-producer/consumer`，缩范围，不加功能」。
> 本文把这个"11"精确到 API key、版本、最小可用响应，并处理它与实际 console 工具行为的差异。

---

## 1. 先纠正一个数字：11 还是 12

文档一直说"11 API"但从未列清单。按 Kafka 官方协议与 console 工具的实际调用链核对：

| 工具 | 调用链 | API 数 |
|---|---|---:|
| `kafka-console-producer` | ApiVersions → Metadata → Produce | 3 |
| `kafka-console-consumer --group G` | ApiVersions → Metadata → FindCoordinator → JoinGroup → SyncGroup → Heartbeat → Fetch → OffsetFetch → OffsetCommit → ListOffsets → **LeaveGroup** | 11 |
| 两者合并去重 | — | **12** |

差出来的第 12 个是 **`LeaveGroup`（key=13）**，只在 consumer 优雅关闭（Ctrl+C / SIGTERM）时发送。它不参与收发——缺了它，消息照样能生产、能消费，只是退出时客户端打一条 warning。

**定稿口径**：

- **核心 11 个**：Gate 0 停止条件必须是这 11 个全通，缺一即缩范围。
- **`LeaveGroup` 为 P1 降级项**：Gate 0 允许它返回 `UNSUPPORTED_VERSION` 或空响应，Gate 1 必须补上。

这样既守住文档写死的"11"，又不掩盖第 12 个的存在。

---

## 2. 白名单（核心 11）

版本策略见 §4。表中"最低版本"是 spike 必须支持的版本，"客户端默认版本"是 Kafka 4.4 console 工具实际发送的最高版本（通过 ApiVersions 协商后取交集）。

| # | API | Key | 最低版本 | 4.4 客户端默认 | 用途 | 不实现的后果 |
|---:|---|---:|---:|---:|---|---|
| 1 | `ApiVersions` | 18 | 0 | 3 | 客户端启动第一步，探测 broker 支持的 API 版本范围 | **全部失败**——客户端不知道该用哪个版本 |
| 2 | `Metadata` | 3 | 0 | 12 | 发现 topic → partition → leader、broker 地址 | **全部失败**——客户端找不到 leader，无法路由 |
| 3 | `Produce` | 0 | 0 | 11 | producer 追加消息 | console producer 发不出 |
| 4 | `Fetch` | 1 | 0 | 16 | consumer 拉取消息 | console consumer 收不到 |
| 5 | `ListOffsets` | 2 | 0 | 8 | `--from-beginning` / 无已提交位点时定位起始 offset | consumer 不知道从哪读 |
| 6 | `FindCoordinator` | 10 | 0 | 6 | 找到 group 的 coordinator broker | 带 `--group` 时无法加入组 |
| 7 | `JoinGroup` | 11 | 0 | 9 | consumer 加入 group，触发 rebalance | 带 `--group` 时卡在 join |
| 8 | `SyncGroup` | 14 | 0 | 5 | 接收分区分配结果 | 拿到 memberId 但不知道读哪个 partition |
| 9 | `Heartbeat` | 12 | 0 | 8 | 维持 group membership，检测 rebalance | 会话超时，反复 rebalance |
| 10 | `OffsetFetch` | 9 | 0 | 9 | 读取已提交的 group 位点 | 每次都从头读（或报错） |
| 11 | `OffsetCommit` | 8 | 0 | 9 | 提交 group 位点 | 位点无法持久化，重启丢进度 |

**P1 降级项（第 12）**：

| # | API | Key | 最低版本 | 用途 | Gate 0 允许 |
|---:|---|---:|---:|---|---|
| 12 | `LeaveGroup` | 13 | 0 | 优雅退出时离开 group | 返回空响应/不支持即可，Gate 1 补齐 |

---

## 3. 明确不在白名单（V1 不做）

这些是"11 API"的另一半边界——不是漏了，是明确不做：

| 类别 | API | 原因 |
|---|---|---|
| 事务 / EOS | `InitProducerId`(22)、`AddPartitionsToTxn`(24)、`AddOffsetsToTxn`(25)、`EndTxn`(26)、`TxnOffsetCommit`(28) | v2，架构文档 §6 明确排除 |
| 新消费组协议 | `ConsumerGroupHeartbeat`(68)、`ConsumerGroupDescribe`(69) | KIP-848；客户端**不默认启用**（见 §5），v1 不实现 |
| 管理类 | `CreateTopics`(19)、`DeleteTopics`(20)、`AlterConfigs`(33) 等 | topic 由配置/控制面预置，console 工具不依赖 |
| 鉴权 | `SaslHandshake`(17)、`SaslAuthenticate`(36) | v1 无鉴权，内网部署 |
| 查询类 | `DescribeGroups`(15)、`ListGroups`(16)、`OffsetForLeaderEpoch`(23) | console 收发不依赖；`OffsetForLeaderEpoch` 在 Gate 2 做 ISR 时再评估 |

---

## 4. 版本协商策略（spike 能否跑通的关键）

Kafka 协议的版本由客户端先发 `ApiVersions` 探测、再根据 broker 返回的范围取交集决定。**因此 spike 不必实现 4.4 的默认高版本**——只要在 `ApiVersions` 响应里声明较低版本范围，客户端会自动降级到我们能解析的版本。

**规定的声明范围**：

| API | 我们声明 | 理由 |
|---|---:|---|
| 全部 11 + LeaveGroup | `min=0, max=0`（首版） | 全部用 v0 非 flexible 帧，规避 tagged fields 与 UUID 类型解析；先跑通，再逐API提版本 |

配套的取舍：

- **v0 没有 flexible fields**（无 tagged fields 尾部），解析最简单，适合 spike。
- 代价：`Metadata v0` 响应里 broker 只有 `host/port`，没有 rack / broker id 扩展字段——单机够用。
- **`ApiVersions` 本身必须能解析 v3 请求**：4.4 客户端第一步发的是 ApiVersions v3（flexible）。broker 可用"读到 apiKey=18 就忽略后续字段、直接回 v0 格式响应"的方式绕过——客户端接受低于请求版本的响应。
- 升级顺序：跑通 v0 后，按 `ApiVersions → Metadata → Produce → Fetch` 顺序提版本，每个 API 单独提，差分测试跟一个。

> 这是"停止条件优先"的具体化：Gate 0 要的是 console 工具连通，不是协议版本全覆盖。

---

## 5. 为什么经典协议路线成立（KIP-848 的核实）

一个会让白名单整体作废的风险：Kafka 4.x 是否默认用新消费组协议（KIP-848，`ConsumerGroupHeartbeat` key=68）？若"是"，上面 9 个 group 相关 API 一个都用不上。

核实结果（Kafka 官方文档原文）：

> `group.protocol`: "The group protocol that the consumer uses. The supported values are classic or consumer. **The default value is classic.**"
>
> "Since Apache Kafka 4.0, the Consumer fully supports the new Consumer rebalance protocol. **However, the protocol is not enabled by default.** The `group.protocol` configuration must be set to `consumer` to enable it."
>
> 演进时间表（KIP-1274）：4.3 仅打 warning；**5.0 才把默认值改成 consumer**；6.0 客户端移除 classic 支持（broker 侧仍保留）。

**结论**：Kafka 4.4 console consumer 默认走 classic protocol，上面 11 API 白名单成立。但要在文档里留一条过期条件：

> **当目标客户端升到 Kafka 5.0+ 时，本白名单的 group 部分（#6–#11）需重新评估**——那时 `ConsumerGroupHeartbeat`(68) 成为默认，经典 6 个 API 将逐步退出客户端主流路径。V1 不做 KIP-848，接受"不支持 5.0 默认 consumer"。

---

## 6. 差分测试要求（Gate 0 的第二个产出）

每个 API 都要有"对跑真 Kafka"的差分测试，因为 wire 格式对 ≠ 客户端行为对。差分测试的结构：

```
同一个 Kafka 客户端请求
      ├── 发给我们 → 记录响应 A
      └── 发给真 Kafka → 记录响应 B
      → 比对：关键字段一致（error_code、baseOffset、leader/hub、assignment、位点）
```

优先级：

| 优先级 | API | 比对重点 |
|---|---|---|
| P0 | `ApiVersions` | api_keys 集合、max/min version |
| P0 | `Metadata` | broker 列表、partition leader、error_code |
| P0 | `Produce` | baseOffset、error_code、throttle_time |
| P0 | `Fetch` | records 字节序列、highWatermark、error_code |
| P1 | `JoinGroup`/`SyncGroup`/`Heartbeat` | memberId、generationId、assignment 字节 |
| P1 | `OffsetFetch`/`OffsetCommit` | committed offset、error_code |

隐性契约（文档 §5 点名的高风险项）由差分测试覆盖：错误码语义、限流响应、rebalance 超时行为。

---

## 7. Gate 0 完成判据（可勾选）

- [x] 11 API 白名单定稿（本文）
- [x] 六项裁判指标（`next-gen-mq-plan-v0.1.md` §4，非本文产出）
- [x] 可复现 bench（`bench/`、`storebench/` + `Provenance.cs`）
- [x] 段格式 v1 设计稿（`segment-format-v1.md`）
- [ ] 差分测试框架跑通（P0 四个 API）
- [ ] `kafka-console-producer` 能连上、能发
- [ ] `kafka-console-consumer` 能连上、能收（带 `--group`）

最后两条是停止条件：**跑不通就缩范围，不加功能**。

---

## 8. 复跑命令（spike 落地后）

`src/dotnet/wirespike/` 是 Gate 0 停止条件的**验证工程**——它不产出可交付的 broker，只用来实证"这 11 个 API 能不能让标准 Kafka 客户端连上、收发"。

```bash
# 起 spike
dotnet run -c Release --project src/dotnet/wirespike -- --port 9092

# 另开两个终端
kafka-console-producer.sh --bootstrap-server localhost:9092 --topic t1
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic t1 --group g1 --from-beginning
```

四个核心 API（ApiVersions / Metadata / Produce / Fetch）先做，group 六个 API 用最小响应兜住，让 console 工具能在带 `--group` 时走完整流程。
