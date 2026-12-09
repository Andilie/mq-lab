# Raft 单组提交延迟：Kommander 实测

日期：2026-12-06　环境：Windows 10.0.19045 / 12 核 / .NET 10.0.11 / loopback
工程：`src/dotnet/raftbench/`（`dotnet run -c Release -- kommander <frameBytes>`）

## 结论摘要

1. **Raft 的往返不慢**：1 KB 消息的 p50 是 **644.6 µs**，和我们的 ISR 多数派确认（685.5 µs）几乎一样。
2. **慢的是大消息**：512 KB 的 p50 是 **5,124 µs**，有效带宽约 **116 MB/s**，比我们的 ISR（765 MB/s）低 **6.6 倍**。
3. **瓶颈是"每条日志都要序列化"**，不是 Raft 协议本身。现成库（gRPC + protobuf + RocksDB）的每 KB 成本约 **8.8 µs**，这条斜率决定了大消息不可用。
4. **反向确认了一件事**：Kommander 用作**元数据层**是合适的——元数据是小消息、低频，645 µs 的往返完全够。

## 实验设置

| 项 | 值 |
|---|---|
| 库 | Kommander **1.16.2**（.NET 10 目标） |
| 节点 | 3 个，同进程，127.0.0.1:8101–8103 |
| 传输 | gRPC over HTTP/2（h2c，Kestrel `HttpProtocols.Http2`） |
| WAL | `RocksDbWAL`，**`syncWrites: false`**（页缓存级持久性） |
| 分区 | partition 1（partition 0 保留给内部） |
| 复制 | `ReplicateLogs(1, "bench", payload, autoCommit: true, gen, term, ct)` |
| 预热 | 10 次 |
| 统计 | 300 次 |

> `syncWrites: false` 是**对 Kommander 有利**的设置——它连 fsync 都不做，仍然比我们慢 6.6 倍。

## 结果

| 帧大小 | p50 | p99 | 吞吐（串行） |
|---|---|---|---|
| **1 KB** | **644.6 µs** | 2,486.5 µs | 1 MB/s |
| 64 KB | 1,219.8 µs | 6,231.8 µs | 45 MB/s |
| **512 KB** | **5,123.9 µs** | 19,316.3 µs | **85 MB/s** |

512 KB 另一次运行：p50 **6,522 µs**、p99 16,994 µs、72 MB/s。**两次差 27%**，说明这个量级下有波动，但量级稳定。

## 分析：拆成"固定往返"和"每 KB 成本"

用三点拟合线性模型 `p50 ≈ base + size × k`：

| 计算 | 结果 |
|---|---|
| 1 KB → 64 KB | (1,219.8 − 644.6) / 63 KB = **9.1 µs/KB** |
| 1 KB → 512 KB | (5,123.9 − 644.6) / 511 KB = **8.8 µs/KB** |

**两段斜率一致，8.8–9.1 µs/KB**，对应有效带宽 **116 MB/s**。

于是延迟可以写成：

```
p50 ≈ 645 µs + 8.8 µs × KB
```

**两项的含义完全不同**：

| 项 | 值 | 来源 | 能不能优化 |
|---|---|---|---|
| 固定往返 | 645 µs | gRPC 一次请求 + 多数派 ack + 提交推进 | 与 ISR 同级，不是问题 |
| 每 KB 成本 | 8.8 µs/KB | **protobuf 序列化 + 反序列化 + RocksDB 写入** | 取决于实现，现成库改不了 |

## 对照：我们的 ISR

| 实现 | 512 KB p50 | 有效带宽 |
|---|---|---|
| **ISR（多数派，页缓存 ack）** | **685.5 µs** | **765 MB/s** |
| Kommander（gRPC + protobuf + RocksDB） | 5,123.9 µs | 116 MB/s |
| 差距 | **7.5×** | **6.6×** |

**为什么差这么多**：ISR 复制的是**原始字节**（`Socket.Send` 直接把段文件内容推给 follower），没有任何编解码；Kommander 要把 512 KB 包成 protobuf 消息，序列化一次、反序列化一次、写 RocksDB 一次。

## 对路线的影响

### 数据面：不用现成 Raft 库

结论不是"Raft 不行"，而是：

> **"用现成的 .NET Raft 库做数据面"不行。** 它们的传输层（gRPC/HTTP）和日志格式（protobuf 条目）是为小消息设计的，8.8 µs/KB 的固定成本无法通过调优消除。

要做 Redpanda 那条路，必须**自己写零拷贝的 Raft**：批量 AppendEntries、二进制协议、日志段直接映射，不走序列化。那是 6 个月起步的工作，且正确性风险高于 ISR。

### 元数据面：Kommander 合适

645 µs 的往返，对"每分钟几次"的元数据操作完全不构成问题。而且 1.16.2 已经具备我们需要的全部能力：

- `SplitPartitionAsync` / `MergePartitionsAsync` / `SetReplicationFactorAsync`（弹性分区，真实现了）
- `GetPartitionGeneration` / `GetPartitionTerm`（epoch 与 term 分离，正好对上我们的 schema）
- `GetPartitionCommitWaitMs` / `GetPartitionLogOpsPerSecond`（内置指标）
- `RegisterStateMachineTransfer`（状态机快照传输）

**这比我们此前对它的评估（"1.5 年、19 星、单人维护"）要成熟得多。** 1.16.2 是个认真的实现。

### DotNext：没测成

DotNext 6.15 没有可直接派生的 `PersistentState`，只有 `IPersistentState` 接口和 `ConsensusOnlyState`（后者不存 payload）。要跑通需派生 `RaftCluster` + 自实现状态机，探索成本超过本对照的边际价值。

**判断**：它同样是"日志条目 + 序列化"，只会改变常数，不会改变量级。而且我们的元数据层已选 Kommander（multi-raft 更贴合分区模型），DotNext 只在"单组、极简、8 年验证"这个定位上有优势。

## 附：HTTP 语义层本身的开销（为什么不序列化也救不了）

用 Kestrel + `HttpClient` 传**原始字节**（`application/octet-stream`，没有任何应用层序列化），扫多档：

| body 大小 | p50 | 分段斜率 |
|---|---|---|
| 0 KB | **342.0 µs** | — |
| 1 KB | 371.7 µs | — |
| 16 KB | 373.2 µs | **0.10 µs/KB** |
| 64 KB | 590.9 µs | **4.54 µs/KB** |
| 256 KB | 1,301.7 µs | 3.70 µs/KB |
| 512 KB | 2,336.3 µs | 4.04 µs/KB |

模型：**`p50 ≈ 342 µs + 4.0 µs/KB`**（约 250 MB/s 的有效带宽）。

### 16KB 拐点不是分帧造成的

曲线在 16KB（HTTP/2 默认 DATA frame 大小）处从 0.1 µs/KB 跳到 4.5 µs/KB，看起来像分帧成本。但把 `MaxFrameSize` 调到 1MB 重测：

| MaxFrameSize | p50 | p99 | 吞吐 |
|---|---|---|---|
| 16 KB（默认） | 2,724.6 µs | 8,747.4 µs | 175 MB/s |
| **1 MB** | 2,571.3 µs（**−5.6%**） | **23,721.8 µs** | 139 MB/s |

**中位数几乎没变，p99 反而恶化 2.7 倍。** 分帧不是瓶颈，调大帧只是让单帧占用更多缓冲、排队更久。

### 真正的成本是多层缓冲

| 路径 | 拷贝次数 |
|---|---|
| 裸 socket | 2（用户缓冲 → kernel → 用户缓冲） |
| Kestrel + HttpClient | **4**（content → h2 发送 Pipe → kernel → h2 接收 Pipe → 应用缓冲） |

这就是 765 MB/s 与 250 MB/s 之间那 3 倍的来源。

**所以"不序列化"救不了 HTTP**：瓶颈不在编码，在语义层的缓冲与状态机。要追回那 3 倍，只能离开 HTTP——自定义二进制帧 + 直接读写 socket。

### JSON 的额外成本

同一链路上加 JSON + base64（Kommander 的 REST 传输形状）：

| 变体 | body | p50 | 有效带宽 |
|---|---|---|---|
| 原始字节 | 512 KB | 2,920.0 µs | 175 MB/s |
| JSON + base64 | **682 KB**（1.33×） | 3,921.4 µs | **174 MB/s** |

**两者带宽几乎相同**——JSON 慢 34% 全部来自 base64 膨胀 1.33 倍，序列化 CPU 可忽略。

### HTTP/3（QUIC）未能验证

本机（Windows 10 19045）Kestrel 直接拒绝绑定 HTTP/3 端点：`Unable to bind an HTTP/3 endpoint`。HTTP/3 需要 Windows 11 / Server 2022 / Linux + msquic，且**强制 TLS**。这个部署前提本身就说明它不适合作为数据面的默认传输。

## Kommander 的优化方向，与我们的形状不匹配

读完它的三份运维/架构文档后，必须修正一个判断：**上面 5.1 ms 不是 Kommander 的常态，是它最不擅长的那种形状。**

### 它有三个默认开启的写优化，我们一个都没吃到

| 优化 | 默认 | 作用 | 我们的场景 |
|---|---|---|---|
| **`WalSingleFsyncCommit`** | **开** | auto-commit 只做**一次** fsync（proposed 落盘 + quorum 即返回），committed marker 延迟写。老路径要两次串行 fsync | 无效（我们 `syncWrites:false`，根本不做 fsync） |
| **`FanOutBeforeLocalWrite`** | **开** | leader 的本地写与 follower append **重叠**，不等自己写完再发 | 部分有效，但省的是 100-200 µs 量级 |
| **`WalGroupCommitLingerMs`** | 关（0） | worker 发现第一个就绪分区后再等一小段（建议 2ms），让更多分区共享**一次存储 sync** | **完全无效**（单分区，无可合并） |
| `MaxWalGroupBatchPartitions` | — | 一次 `IWAL.Write` 最多合并多少个就绪分区 | 同上 |
| `MaxWalBatchSize` | 256 | 一次 WAL 写最多合并多少条 entry | 无效（每次只有 1 条 512KB） |

**这些优化的共同前提是：多分区、小消息、并发到达。** 我测的是单分区、512KB 单条、串行提交——三条全反。

### `ReplicateEntries` 也不是为大消息准备的

"异构写合并"（heterogeneous write coalescing）合并的是**同分区内不同 log type 的写**：

```csharp
var r = await raft.ReplicateEntries(partitionId: 1, entries: [
    new RaftProposalEntry("kv", kvBytes),
    new RaftProposalEntry("lock", lockBytes),
    new RaftProposalEntry("receipt", receiptBytes),
]);
```

它把"三次 `ReplicateLogs` 三次往返"变成"一次往返"，**减少的是 proposal 数和往返次数，不是单条消息的序列化成本**。

对我们的数据面：一个 Kafka 分区 = 一个 Kommander partition，一个 produce 批次 = 一个 entry，**已经没有可合并的不同 type**。

对我们的元数据面：**有用**。一次操作产生 topic 定义 + range map + ACL，可以一次提交。

### 结论修正

| 原结论 | 修正后 |
|---|---|
| "用现成 Raft 库做数据面不行" | **"用现成 Raft 库做单分区大消息不行"**——它的优化全部集中在多分区小消息 |
| 116 MB/s 是 Kommander 的天花板 | 116 MB/s 是**这个形状下**的数字。多分区小消息场景会高得多 |
| Kommander 不适合数据面 | 仍然成立，但理由是**形状不匹配**，不是实现质量 |

这条修正对它更公平，对我们更有用：**它明确了 Kommander 该用在哪一格——元数据，不是消息。**

## 边界

| 项 | 说明 |
|---|---|
| 同进程 3 节点 | CPU 和网卡共享，绝对值偏悲观；但两项对比在同一台机上，相对关系成立 |
| `syncWrites: false` | 对 Kommander 有利（不做 fsync） |
| 单条串行 | 没有 pipelining，吞吐是 `1/延迟` 的倒数，不是上限 |
| 未测批量 | Kommander 有 `ReplicateEntries`（批量接口），可能改善吞吐，但不会改善单批延迟的每 KB 成本 |

## 复跑

```bash
cd G:/mq-lab/raftbench
dotnet run -c Release -- kommander 524288   # 512 KB
dotnet run -c Release -- kommander 1024     # 1 KB
```

清理：`rm -rf data`（三个节点的 RocksDB 目录）。
