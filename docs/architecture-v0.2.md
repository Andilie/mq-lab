# 事件日志引擎 · 架构设计 v0.2

日期：2026-12-07
基线：`architecture-v0.1.md`（保留为历史快照，本文只写增量与修订）

> v0.1 的性能决策全部保留且经三次 CI 验证，不再改动。
> v0.2 补三块 v0.1 留白的东西：**决策总纲的收口、元数据共识与复制单元的探讨、Split 形态的存算分离与 Kahuna 定位**。
> 本文中等号标 "**待验证**" 的假设，是要进 Gate 的测试项，不是结论。

---

## 0. v0.2 相对 v0.1 的变更清单

| # | 变更 | 性质 |
|---|---|---|
| 1 | 新增 §1 决策总纲（引用 `decision-summary.md`） | 收口，不改设计 |
| 2 | 新增 §2 元数据共识探讨：三面分离、分片 Raft 的三个未决问题 | 设计探讨 + 待测项 |
| 3 | 新增 §3 复制单元探讨：per partition、ISR≠共识、真正的规模瓶颈 | 设计探讨 + 待测项 |
| 4 | 新增 §4 Split 形态的存算分离：range 为迁移单位、比 Pulsar 多一跳但不做 quorum 写 | 新设计方向 |
| 5 | 新增 §5 Kahuna/Kommander 定位：元数据与协调层的选择 | 新组件评估 |
| 6 | 修订 §7.5 的适用范围（controller 隔离只适用于 Standalone/Split） | 澄清 |
| 7 | 修订 §10 V1 范围：明确 exactly-once 与位点面的边界 | 澄清 |

---

## 1. 决策总纲（收口）

性能侧的全部决策已定稿，详见 `docs/decision-summary.md`：

1. **缓冲**：池化 + Span/Memory 语义，每批零分配
2. **写路径**：攒 16KB 批 → 页缓存 ack → 等多数派副本 → 窗口 4 → 后台批量 fsync
3. **读路径**：明文冷段走 OS 零拷贝，TLS 无零拷贝可用
4. **索引**：不可变有序数组 + 原子替换

**性能已不是风险项**。剩余工作投入正确性（段格式崩溃恢复、ISR 边界、HW/leaderEpoch）与架构能力（Split 存算分离、协调层），而不是继续压延迟。

---

## 2. 元数据共识探讨

### 2.1 元数据不是一件事，是三件事

把它们塞进同一个共识组是 KRaft 常被诟病的地方。三个面的访问模式完全不同：

| 面 | 频率 | 一致性要求 | 能否丢 | 进共识？ |
|---|---|---|---|---|
| 定义面（config/schema/ACL） | 极低 | 强一致 | 否 | ✅ |
| 路由面（owner/range/term） | 中（切换时突发） | 强一致 | 否 | ✅ |
| 位点面（consumer offset） | 高 | 最终一致即可 | **可重算** | ❌ 本地 KV + 异步 |

**位点不进共识的理由不是"性能"，是"语义"**——位点本质是 hint，错了最多导致重复消费。

**但必须正面回答的反例**：exactly-once 需要位点与数据在同一个事务边界内。既然位点走本地 KV，EOS 就必须靠**事务标记写到数据日志**（Kafka 的做法），不能靠位点存储。

> **修订 v0.1 §10**：明确 v1 声明"位点最终一致 + EOS 走事务日志"两条独立路径，v1 不做 EOS（原已排 v2），但架构上留出接缝，不把 EOS 预设成"位点进共识"。

### 2.2 分片 Raft 的三个未决问题

v0.1 说"分片 Raft"，但未定三件关键事：

**① 分片键按什么？**

- 按 `{tenant}/{ns}` 哈希：简单，但大租户形成热点分片
- 按 topic 哈希：分布均匀，但同一 ns 下 topic 散到不同分片，批量操作（删 ns）要跨分片
- **v1 决策：固定 16–32 个分片，不做自动分裂**。Kommander 虽有 `SplitPartitionAsync`，但先观察真实分布再决定是否需要动态分裂。**待验证**：真实租户规模下的分片负载分布。

**② 跨分片操作怎么办？**

`MOVE topic`、`RENAME ns` 若源和目的落在不同分片，需要分布式事务，Kommander 不提供。

**v1 决策：API 层直接禁止这类操作**，而不是运行时报错。schema 预留字段，v2 上两阶段提交。这是"能力边界写进 API"——比假装支持诚实。

**③ controller 隔离与 Embedded 形态冲突**

v0.1 §7.5 要求 controller 独立节点/故障域/磁盘，这在 Standalone（3 节点）和 Split 成立，但 **Embedded 是进程内的，没有"独立节点"**。

> **修订 v0.1 §7.5**：三条硬约束标注为**只适用于 Standalone 与 Split**。Embedded 用单节点共识（或内存 + 快照），不承诺同等级别的可用性，SLA 在形态文档中分别声明。

### 2.3 一个待验证假设（当前最大未验证风险）

> "645 µs 的元数据往返完全够用"——来自 `raft-bench.md` 的**单次提交**实测。

真实场景中，controller 切换会突发大量元数据操作。10 万 topic 重新选举 leader 时，645 µs × 10 万 = **64 秒**，不可接受。

**Gate 项**：补测**批量提交吞吐**与**leader 切换风暴下的元数据 p99**，而不是只看单次延迟。这是元数据层目前最大的未验证风险。

---

## 3. 复制单元探讨

### 3.1 粒度：为什么是 per partition

复制单元是故障域与并行度的权衡：

- **全局单组**：串行瓶颈，一个分区落后拖慢全部 → 否决
- **per topic**：大 topic 内部无法并行复制 → 否决
- **per partition**：✅ 独立 leader、独立 ISR、独立 HW，故障隔离且并行

### 3.2 ISR 不是共识——这是特性不是缺陷

- **数据面 ISR**：leader 维护 ISR 和 LEO，**不跑选举协议**
- **控制面 Raft**：controller 跑共识，负责指派 leader

**为什么这样分工**：Raft 要求日志条目序列化（`raft-bench.md` 实测 **8.8 µs/KB**），ISR 复制原始字节（**685 µs / 512KB，765 MB/s**）。把选举从数据路径拿走，数据路径才能保持零拷贝。

**代价**：leader 选举正确性完全依赖 controller 与数据面的 term 交互。这是 `leaderEpoch` 存在的原因（KIP-101 那类问题：网络延迟下 follower 用旧 HW 截断，丢已提交数据）。

> **不变量**：副本只接受 term ≥ 自己已知最大 term 的 leader 写入；截断按 epoch 不按 offset。

### 3.3 真正的规模瓶颈不是 Raft 组数

数据面用 ISR 不用 Raft，所以"10 万分区 = 10 万 Raft 组导致心跳爆炸"**不存在**（只有元数据层用分片 Raft，组数远小于分区数）。真正的瓶颈是：

| 瓶颈 | 性质 | 状态 |
|---|---|---|
| fd 数：10 万 topic × 4 分区 × 3 文件 = 120 万 | 存储布局问题（v0.1 §2.5 已处理） | 已知 |
| controller 切换风暴：分区越多，重新指派的分区越多 | 元数据层突发压力 | **待验证**（同 §2.3） |
| ISR 心跳：1 万分区 × 2 msg/s = 2 万 msg/s 控制流量 | 可承受但需实测 | **待验证** |

### 3.4 待验证假设

> "RF=3, minISR=2 能容忍 1 节点故障"

数学正确、工程待验证。**Gate 项**：kill -9 一个 broker 后，测量"从故障到 HW 重新推进的时间"——这个数字目前没有，直接决定 SLA。

---

## 4. Split 形态：吸收 Pulsar 的存算分离

### 4.1 核心判断

**range 是扩容与迁移的单位**——这是从 Pulsar ledger 与 Kafka 分区之间取的折中。

| 层 | 状态 | 扩容触发 | 动作 |
|---|---|---|---|
| Broker | 无状态（协议适配·路由·攒批） | CPU/连接数高 | 加实例，不动数据 |
| 存储节点 | 有状态（段文件 + ISR） | 容量/IO 高 | 加节点，搬 range |
| 控制面 | Kommander / Kahuna | 元数据操作慢 | 独立扩容，隔离故障域 |

### 4.2 三个机制

1. **broker 不持有日志**。收到 append 后查控制面的 range map，找到 range owner，把批推给存储节点。与 Pulsar broker 推给 bookie 同构，只是我们推给"有 ISR 的存储节点"而非"无脑 quorum bookie"。

2. **range 迁移是原子操作**。控制面改 range map 的 owner + term（+1），新 owner 开始接收，旧 owner 被 fence。用 v0.1 schema 已有的 `epoch`/`term` 分离，不造新机制。

3. **数据面路径不变**。存储节点内部仍是 ISR + HW + 段文件，单跳原始字节复制。存算分离只发生在 broker→存储这一跳，**不牺牲 765 MB/s 的稳态性能**。

### 4.3 为什么"多一跳但不做 quorum 写"

这是 Split 形态最关键的设计选择，需要讲透。

**Pulsar 的 quorum 写**：broker 把同一份 entry 并行写到 N 个 bookie，等 quorum（默认写 2/3）返回。bookie 之间**没有复制关系**——每个 bookie 独立存一份，LAC 由 bookie 自己维护，broker 无状态。

**我们的做法**：broker 只推给 1 个存储 leader，由 leader 做 ISR 复制到 followers，等多数派 ack。

**为什么不做 quorum 写，四条理由**：

| # | 理由 | 展开 |
|---|---|---|
| 1 | **复制责任放对层** | quorum 写要求 broker 知道所有副本位置（ensemble），写失败时要切 ensemble/fragment——这是 Pulsar 复杂度的主要来源。我们把复制责任放在存储层，broker 只做路由和攒批，**真正无状态** |
| 2 | **broker 出站带宽不放大** | Pulsar broker 出站带宽 = 写入带宽 × 复制因子（写 N 份）；我们 broker 出站 = 写入带宽 × 1。**这是数量级差异**，XL 档尤其关键 |
| 3 | **与段文件格式兼容** | 我们的复制单位是段文件的原始字节流，leader 持有完整段、follower 从 leader 追。quorum 写下每个 bookie 独立存 entry，没有"连续段"概念，与我们的稀疏索引/恢复格式不兼容 |
| 4 | **保留单跳最优复制** | 我们 765 MB/s 来自"原始字节单跳复制"。改 quorum 写等于把数据面重写成 Pulsar，放弃已验证的性能优势 |

**代价要诚实承认**：多一跳 broker→存储的网络延迟，且存储 leader 成为该 range 的写入瓶颈（用 range 分片分散）。**这是"吸收 Pulsar 的形，保留 Kafka 的核"。**

### 4.4 待验证假设（Gate 3）

| 项 | 为什么必须测 |
|---|---|
| range 迁移时该 range 的写入 p99 抖动 | 迁移中是否停顿，决定 SLA |
| broker→存储跨节点那一跳的额外延迟 | 现有跑分全是同进程/loopback，没有跨节点数据 |
| broker 出站带宽不放大是否成立 | §4.3 理由 2 的实证 |

**这些决定 Split 形态能不能真的打规模，不是理论问题。**

---

## 5. Kahuna / Kommander：元数据与协调层的选择

### 5.1 查证结论（2026-12-07）

一个重要的认知修正：**Kahuna 不是 Raft 库，是 .NET 版 etcd**——分布式锁 + 强一致 KV + 幂等序列号三件套，底层才用 Kommander（我们已在用）。

技术栈：

```
Kahuna.Server / Client / CLI / K8s Operator
  └── Kahuna.Core (MVCC + Percolator 式 2PC + Script DSL)
        └── Kommander (分片 Raft 共识)   ← 我们已在用这一层
              └── Nixie (Actor 运行时)
```

- MIT 协议，同一作者（Phalcon 框架的 Andrés Gutiérrez），2025-02 开坑，900+ commit
- **公开 Jepsen 测试**：register / lock / append / sequencer / membership，故障注入覆盖网络分区、杀进程、进程暂停、成员变更
- `FINDINGS.md` 诚实记录抓到并修复的 bug（fencing token 回滚、snapshot 版本回绕）——这是成熟度的真实证据
- 存储可插拔：RocksDB / SQLite / 内存；甚至 thread-free 跑在 WASM

### 5.2 对我们的意义

| 场景 | 选择 | 理由 |
|---|---|---|
| v1 元数据（定义面/路由面） | **Kommander**（现有） | `SplitPartitionAsync` / `GetPartitionTerm` 正好对上 epoch/term schema，集成成本低 |
| v1 消费组协调、锁、租约 | **待决策：自建 vs Kahuna** | Kahuna 补齐了我此前指出的缺口（ephemeral node + notification），且共识层是同一个 |
| Split 形态元数据后端 | **Kommander 或 Kahuna** | 不引入 Oxia 等新共识组件，避免多一套运维 |

**关键判断**：Kahuna 压在 Kommander 之上，所以引入 Kahuna **不是换共识层，是在同一个共识层上加能力**。这比引入 Oxia 自然得多。

### 5.3 与 Oxia 的对比（为什么倾向 Kahuna 而非 Oxia）

上一轮我们对比了 Oxia 有而我没有的 ephemeral + notification。查证后修正：**这个生态位 Kahuna 更贴合我们**——同为 .NET、同底层 Kommander、有 Jepsen、有 2PC 事务。Oxia 是 Apache 的独立 KV 服务，引入意味着新共识 + 新运维组件。

**决策：v1 保持 Kommander；消费组协调/锁/租约在 v1.5 评估直接接入 Kahuna，而不是自建。**

---

## 6. 与 Pulsar / Oxia 的定位对比（诚实边界）

| 系统 | 本质定位 | 复制单元 | 提交边界 |
|---|---|---|---|
| **我们** | 事件日志引擎（消息语义） | partition 内 ISR | HW = min(ISR LEO) |
| **Pulsar** | 存算分离 pub/sub | BookKeeper ledger/fragment | LAC，broker 无状态 |
| **Oxia** | 强一致字节 KV（协调服务） | shared log 分片 | Raft commit |

**我们不是在"超越"谁，而是在选不同的平衡点**：

- **对 Pulsar**：稳态吞吐/延迟有结构优势（单跳 vs 多跳+quorum），弹性/切换速度处劣势。Split 形态要补的正是后者。
- **对 Oxia**：不是竞争，是组件选择。我们的元数据层可以做成 Oxia 的样子（加 ephemeral + watch），或在 Split 形态接入 Oxia 当元数据后端——但 Kahuna 是更自然的选择（§5.3）。

**真实差距不在性能，在两个架构能力**：

1. Pulsar 式 ledger 级弹性（我们 range 级更粗）
2. Oxia/Kahuna 式 ephemeral + notification（我们 v1 没有）

这两者都不是 v1 必须，列入 v2 方向。

---

## 7. Gate 清单新增项（来自本文的待验证假设）

| # | 测试项 | 来源 | 目标版本 |
|---|---|---|---|
| G-M1 | 元数据批量提交吞吐 + leader 切换风暴下的 p99 | §2.3 | v1 |
| G-M2 | kill -9 broker 后 HW 重新推进时间 | §3.4 | v1 |
| G-M3 | ISR 心跳在 1 万分区下的控制流量实测 | §3.3 | v1.1 |
| G-S1 | range 迁移时该 range 写入 p99 抖动 | §4.4 | v1.1（Split） |
| G-S2 | broker→存储跨节点那一跳的额外延迟 | §4.4 | v1.1（Split） |
| G-S3 | broker 出站带宽不放大（§4.3 理由 2 的实证） | §4.4 | v1.1（Split） |

---

## 8. V1 范围的修订（相对 v0.1 §10）

不变：V1 覆盖 S/M 档，11 个 API、单机 + 3 节点 ISR、段文件、稀疏索引、崩溃恢复、消费组、acks=0/1/all。

**新增明确声明**：

- 位点面走本地 KV + 异步，不进共识；EOS 排 v2，且实现路径是事务日志而非位点存储
- controller 隔离三条硬约束只适用于 Standalone/Split，Embedded 不承诺同级 SLA
- 跨分片元数据操作（MOVE/RENAME）在 v1 API 层禁止，不是运行时报错
- 元数据层选 Kommander；Kahuna 评估排 v1.5
