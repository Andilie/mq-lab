# 事件日志引擎 · 架构设计 v0.1

> 一句话：**一套代码，三种形态；核心只有两条路径——追加写、按 offset 读。**

---

## 1. 三种部署形态

| 形态 | 启动方式 | 数据 | 元数据 | 适用 |
|---|---|---|---|---|
| **Embedded** | `new SwEngine(opts)` 进程内 | 本地段文件 | 内存 + 可选单文件快照 | 边缘、测试、进程内管道 |
| **Standalone** | `sw serve` 单进程 | 本地段文件 | 内嵌 Kommander（1 或 3 节点） | 单机、小集群、自承载 |
| **Split** | broker 无状态 + 存储节点 | 存储节点段文件 / 对象存储 | Kommander 或 Oxia | 大规模、多租户、公有云 |

**三种形态是并列的，不是"主推 + 可选"。** 同一份代码，用配置切换；差异只体现在 `IMetadataStore` 和 `IDevice` 两个实现上。

**目标不设规模上限**：从单机嵌入到公有云多租户，都在这套架构的射程内。代价是存储布局必须随规模切换（见 §2.5）。

---

## 2. 模块分层（依赖严格单向，禁止反向）

```
Protocol 适配层     Kafka 4.x wire（11 API）· Native · gRPC
────────────────────────────────────────────────────────
Broker Core         range 路由 · 消费组协调 · 限流 · ACL
────────────────────────────────────────────────────────
Replication         ISR / HW / 切换      │  Metadata  分片 Raft · term fencing
────────────────────────────────────────────────────────
Log                 段文件 + 索引 + 恢复  │  Offset    本地 KV · 异步复制
────────────────────────────────────────────────────────
Device             本地文件 · mmap · S3
```

**三条依赖铁律：**

1. **Log 不依赖 Metadata**。Log 只认 `(rangeId, offset)`，不知道谁是 owner
2. **Protocol 不依赖 Log**。协议层只做编解码 + 校验，内层用统一模型
3. **Device 之上不出现 `File`/`Socket`**。所有 IO 走 `IDevice`，否则 S3 形态做不出来

---

## 2.5 规模档位与存储布局（决定成败的一节）

目标规模不设上限，但**存储布局必须随规模切换**，否则文件描述符会先崩。

| 档位 | topic 数 | 存储布局 | 元数据加载 | 典型形态 |
|---|---|---|---|---|
| **S** | < 100 | 每分区独占段文件 | 全量常驻 | Embedded / 边缘 |
| **M** | 100 – 10k | 同上 + 稀疏索引 | 活跃常驻 + 冷按需 | Standalone / 自承载 |
| **L** | 10k – 1M+ | **共享日志 + 每 topic 索引**，或**对象存储按前缀分 topic** | 分片 + LSM 冷热 | Split / 公有云 / 多租户 |

### 为什么 L 档必须换布局

10 万 topic × 4 分区 × 3 个文件（log / index / timeindex）= **120 万个文件**。

Linux 单进程 fd 上限通常 65535，调优可到百万但会拖垮内核——**Kafka 建议单 broker < 4000 分区，正是这个原因。**

两条出路：

1. **共享日志**：多个小 topic 混写一条 append log，每 topic 一份稀疏索引。文件数 = 组数，可控。
   代价：保留期只能按组统一，隔离变差，热点会串。
2. **对象存储**：每 topic 一个对象前缀，**对象存储没有 fd 概念**，天然免疫。
   代价：延迟高一档，必须有本地缓存层兜底。

### 结论

- 本地部署、规模有限 → **段文件**（延迟最低）
- 公有云、多租户、海量 topic → **对象存储为主**（无 fd 限制，这是结构性优势）

`IDevice` 抽象的作用，就是让这个切换是**配置**，不是重写。

---

## 2.6 多租户（L 档必需）

| 能力 | 要求 |
|---|---|
| 配额 | 每 tenant 的写入字节/秒、topic 数、存储上限 |
| 限流 | 超配额返回可重试错误，**静默丢消息是不可接受的** |
| IO 隔离 | 按 tenant 分组的 writer 队列，防止一个租户打满磁盘 |
| 计量 | 每 tenant 的字节数与请求数（计费维度） |
| namespace | `{tenant}/{ns}/{topic}` 三级，ACL 前缀匹配 |

---

## 3. 写入路径（produce）

```
1. 解码 batch → 校验 CRC / 结构 / 幂等序列号
2. 路由：offset 落在哪个 range → 查 range map（本地缓存）
3. 校验所有权：(rangeId, epoch, term) == 自己当前持有的
4. append 到段文件（写 page cache，不 fsync）
5. 并行：向 ISR followers 推送（pipelined）
6. ack 点（按 acks 配置）：
     acks=0  → 立即返回
     acks=1  → 本地 append 完成
     acks=all→ ISR 全部追上 HW（不要求 fsync）
7. 后台线程：每 5s 或每 64MB fsync 一次
8. 段满 1GiB → 封口 → 异步上传 S3（若配置冷层）
```

**关键决策：ack 等副本，不等 fsync。**
依据：本机实测 fsync 会让守持久化吞吐停在 40 万级，而副本冗余既能扛整机故障，又不进入写路径的延迟。

---

## 4. 读取路径（fetch）

```
1. 客户端给 (topic, range, offset, maxBytes)
2. 稀疏索引查找 → (segment, fileOffset)
3. mmap 映射该段 → sendfile 直接吐给 socket（零拷贝）
4. 跨段继续；冷段从 S3 拉回本地缓存目录（读穿）
```

**读路径不经过托管堆**——这是 3.8GB/s 的前提，任何"先读进 byte[] 再写 socket"的实现都会掉一个数量级。

---

## 5. 段文件格式

```
segment-<baseOffset>.log
  ┌ record batch ────────────────────────────────┐
  │ magic(4) ver(1) flags(1) len(4) crc32c(4)    │  16B
  │ baseOffset(8) lastOffset(8) ts(8)            │  24B
  │ producerId(8) epoch(2) compression(1) count(4)│ 15B
  │ payload（压缩后的 records）                    │
  └──────────────────────────────────────────────┘

segment-<baseOffset>.index    每 4KB 一条： [relOffset(4) filePos(4)]
segment-<baseOffset>.time     每秒一条：   [ts(8) relOffset(4)]
```

- **sparse index 占比 < 1%**（4KB 一条，8 字节）
- **恢复**：从尾部往前扫，找第一个 CRC 正确的 batch，截断其后所有内容（torn tail）
- **删除**：整段删除，O(1)，不需要 compaction / VACUUM

---

## 6. 元数据 schema

```
/{tenant}/{ns}/{topic}/meta
    { version, config, schemaRef, aclRef }

/{tenant}/{ns}/{topic}/ranges
    { version, epoch,
      [ { rangeId, startKey, endKey, owner, term } ] }
```

- `epoch` = 拓扑代数（split/merge 时 +1）
- `term` = 所有权代数（切换 owner 时 +1）
- **两者不能混用**：分裂期间 epoch 变、term 不变；切换时 term 变、epoch 不变
- v1 只做**固定分区**（range = partition，哈希分配），schema 预留 epoch/term，v2 再上 key-range 自动分裂

### 6.1 冷热分离（L 档的前提）

**不能让所有 range map 常驻内存**，否则就是 KRaft 的病。

| 项 | 规则 |
|---|---|
| 活跃判定 | 最近 5 分钟内有 produce/fetch 的 topic |
| 活跃集 | range map + 元数据常驻，上限可配（默认 1 万 topic） |
| 冷 topic | 只保留 key 存在性，range map 按需从 LSM 加载 |
| 淘汰 | LRU |
| 目标 | **10 万 topic 时元数据常驻 < 100MB** |

没有这一条，L 档不成立——它会退化成"更快的 KRaft"。

---

## 7. 复制与故障矩阵

ISR 模型：leader 维护 `ISR + 每个 follower 的 LEO`，follower 主动 fetch，`HW = min(ISR LEO)`。

| 故障 | 行为 |
|---|---|
| follower 落后 > 10s | 移出 ISR，继续追赶，不影响写入 |
| leader 挂 | controller 指派新 leader（term+1），旧 leader 恢复后先被 fence 再追日志 |
| 磁盘写满 | 拒绝写入并返回明确错误码，已 ack 数据不丢 |
| 段 CRC 失败 | 从副本修复；无副本则隔离该段并告警 |
| 进程崩溃 | 启动扫描 → 截断残缺尾部 → 从 HW 之后重新同步 |

**三条不变量**（写进代码注释，也写进测试）：

1. 前缀一致：已提交 index i 的条目，在每个提交到 i 的副本上相同
2. 提交 = quorum 持久化
3. term 单调 + 写 fencing：副本只接受当前 term 的 leader 写入

---

## 7.5 Controller 部署约束（gray failure 的教训）

共识协议选型之外，**部署拓扑对可用性的影响更大**。一个跑在拥挤机器上的 Raft leader，比一个跑在干净节点上的协议差得多。

### 问题

- **慢 leader**：controller 若与 broker 共享 CPU/磁盘，一次 GC 或一次磁盘刷盘就可能让所有元数据操作卡住
- **检测本身很慢**：leader 崩溃后，故障检测 + 重新选举期间系统处于不可用状态
- 这两点在压测中通常看不出来（压测时机器是干净的），只在生产高负载时暴露

### 三条硬约束

| # | 约束 | 理由 |
|---|---|---|
| 1 | **controller 独立节点**，不跑 broker、不跑存储 | 避免数据面的 IO/GC 干扰元数据提交 |
| 2 | controller 与 broker **分属不同故障域**（机架/可用区） | 单机架断电不应同时带走两者 |
| 3 | controller 的磁盘与数据盘**物理分离** | 元数据写入量小但延迟敏感，不能排在日志刷盘后面 |

### 监控与验收

- **独立监控** controller 的 follower lag、commit 延迟 p99，不混进 broker 指标
- **故障注入验收**：把 controller 所在节点 CPU 打满至 90%，元数据操作 p99 劣化不得超过 2 倍
- 这条测试要进 Gate 2 的验收清单——它比"kill -9 leader"更接近真实事故

---

---

## 8. 安全（两套模型）

| | Embedded | Split |
|---|---|---|
| 网络面 | 无 | mTLS（节点间）+ SASL/SCRAM（客户端） |
| 授权 | 不适用（进程内） | topic 级 ACL，前缀匹配 `{tenant}/{ns}` |
| 静态加密 | 可选，按段 AES-GCM | 可选 |
| 审计 | 无 | 元数据变更 + 认证事件 |

**认证 ≠ 授权**——这两个从第一天就分开设计。

---

## 9. 模块与工作量

| 模块 | 内容 | 估时 |
|---|---|---|
| Device | 本地文件 · mmap · S3 | 2 周 |
| Log | 段格式 · 索引 · 恢复 · 保留 | 4 周 |
| Replication | ISR · fetch · HW · 切换 | 5 周 |
| Metadata | schema · CAS · watch · Kommander 适配 | 3 周 |
| Offset Store | 本地 KV + 异步复制 | 1 周 |
| Protocol | Kafka wire 11 个 API | 6 周 |
| Broker Core | 路由 · group coordinator · 限流 | 4 周 |
| DST + 差分测试 | 模拟器 · 故障注入 · 与真 Kafka 对跑 | 贯穿全程 |

**合计约 25 周**（不含 DST，因为它是持续投入）。

---

## 10. V1 范围

**V1 覆盖档位 S / M**（单机到数千 topic），存储布局用独占段文件。

**做**：11 个 API、单机 + 3 节点 ISR、段文件、稀疏索引、崩溃恢复、消费组（经典协议）、acks=0/1/all、`IDevice` 抽象（本地文件 + mmap）

**不做（分别排到哪个版本）**：

| 功能 | 排期 | 理由 |
|---|---|---|
| 对象存储设备 + 冷层卸载 | v1.1 | L 档的基础，且不影响热路径 |
| 元数据冷热分离 | v1.1 | L 档的前提，先做对单 shard 再说 |
| 多租户配额 + 限流 | v1.5 | 公有云形态必需，S/M 档用不上 |
| 共享日志布局（小 topic 归组） | v1.5 | 只在纯本地部署 + 海量小 topic 时需要 |
| 事务消息 / EOS | v2 | 最硬的一块，且需要大量差分测试 |
| 弹性分区（key-range split） | v2 | schema 已预留 epoch |
| Connect / Streams / Web UI | v3+ | 生态，不是内核 |

---

## 11. 关键风险

| 风险 | 对冲 |
|---|---|
| Kafka 客户端隐性契约（错误码、限流、rebalance 超时） | 差分测试：同客户端对跑真 Kafka |
| ISR 边界（HW 推进、unclean 选举） | DST 枚举故障序列 |
| 恢复正确性（torn tail、部分写） | 崩溃注入 + CRC + 恢复后全量校验 |
| **controller 成为慢节点（gray failure）** | 独立部署、只跑元数据、独立监控（见 §7.5） |
| 注意力分散到生态 | 严格的"不做清单"，每个功能问"砍了会不会死" |
