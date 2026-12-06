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

| 平台 | 页缓存 ack（多数派） | fsync 后 ack（多数派） | 倍数 |
|---|---|---|---|
| Linux（4 核 runner） | 422 µs | 3,860 µs | 9.1× |
| Windows（12 核 NVMe） | 700–740 µs | 1,962–2,780 µs | 2.8–3.8× |

两个平台方向一致：**fsync 进 ack 路径会把延迟预算吃光**。副本冗余既能扛整机故障，又不进热路径。

### 3.1 已定稿的实现选择（有实测支撑）

| 环节 | 选择 | 依据 |
|---|---|---|
| 缓冲租用 | `ArrayPool<byte>.Shared` | 0 B/op；`MemoryPool` 24 B/op（接口装箱税），其余池差异是噪声 |
| **禁止** | 每批 `new byte[]` | 96 µs（Linux）/ 225 µs（Win），是纯拷贝的 7–12 倍，且每 7 批触发一次 Gen2 |
| 落盘 | `RandomAccess.Write(handle, span, offset)` | p50 118.7 vs `FileStream` buffer=0 152.6、buffer=1M 205.3；**主因是无共享文件位置**，速度优势只有 10–28% |
| **日志追加路径不用** | `FileStream` | 共享 `Position` 要加锁；1 MB 缓冲多一次拷贝（+34%）；p99 上 64K 缓冲反而最好（320 vs 406 µs），说明速度差异在噪声边缘 |
| **日志追加路径不用** | 异步 `WriteAsync` | 源码证实是线程池 + `pread`，无 io_uring；实测 1.9× 慢（118.7 → 227.8），p99 406 → 509 |
| **禁止** | `FileOptions.WriteThrough` | p99 32.7 ms——每次写都等落盘 |
| **不采用** | scatter 写（`IReadOnlyList` 重载） | API 存在且语义正确（校验通过），但省 20 µs 拷贝 ≈ 付相近量级开销，净收益为 0 |
| 收包 | `ReadExactlyAsync` 直落目标缓冲 | 与 `Pipe` 在 Linux 上等价（4.79 vs 4.56 GB/s），代码更短 |
| 小请求网关 | `Pipe` + `SequenceReader` | 一包多帧时快 4 倍（syscall 200,000 → 1,562） |
| **禁止** | mmap 直读日志区 | 缺页税 0.198 ms/帧 > 省下的拷贝 0.175 ms/帧（Linux）；Windows 上 p99 崩到 9.7 ms |
| 复制发送 | 串行即可 | 并行只快 1–5%，两次测量均未复现早期的 20% |
| 索引 | 不可变有序数组 + 原子替换 | 重建 3.9 ms vs Dictionary 17.0 / Frozen 42.2；查找慢 3 倍但只占 fetch 的 1% |

### 3.2 这些"不用"的边界

上表里三条"不用"**只对日志追加路径成立**，别推到全项目：

| 场景 | 用什么 | 理由 |
|---|---|---|
| 日志追加（高吞吐、多写者、固定偏移） | `RandomAccess` **同步** | 无共享位置、无缓冲拷贝、无排队开销 |
| 需要 `Stream` 接口（`GZipStream` / `CryptoStream` 的上游） | `FileStream` | 那是它的主场 |
| 请求作用域 IO（HTTP handler、后台任务） | **异步** | 不能让请求线程被磁盘卡住，这里异步就是对的 |
| 元数据小文件（KB 级、低频） | `File.WriteAllBytes` / `FileStream` | 怎么简单怎么来，性能无关 |

**唯一无条件禁止的是 `WriteThrough`**——它把 fsync 塞进每一次写，p99 从 406 µs 变成 32.7 ms，没有任何场景需要这个。

---

**成本分解（单批 512 KB，2 follower，stop-and-wait）**

| | Linux | Windows |
|---|---|---|
| 网络 | 261 µs（40%） | 675–787 µs（62–73%） |
| follower 落盘 | 288 µs（44%） | 212–314 µs（20–29%） |
| leader CPU | 100 µs（15%） | 86–98 µs（8–9%） |
| **合计** | **649 µs（809 MB/s）** | **1,085 µs（484 MB/s）** |

比例是**平台相关**的：Linux 的 loopback 快 2.4 倍，落盘因此升到与网络并列。**不要把百分比写进设计，只把"两者都要优化"写进去。**

---

## 4. 读取路径（fetch）

```
1. 客户端给 (topic, range, offset, maxBytes)
2. 稀疏索引查找 → (segment, fileOffset)
3. 按段的冷热分两条路：
     热段（未封口，仍在内存缓冲）→ Socket.Send(span)
     冷段（已封口）             → sendfile(2) / TransmitFile
4. 跨段继续；冷段从 S3 拉回本地缓存目录（读穿）
```

**读路径不经过托管堆**——顺序读实测 4.5–4.9 GB/s，任何"先读进 `byte[]` 再写 socket"的实现都会掉一个数量级。

> **.NET 的坑**：`Socket.SendFile` **没有 offset 重载**，只能整文件发送。要"从段文件第 X 字节发 L 字节"，只能 P/Invoke `sendfile`（Linux）/ `TransmitFile`（Windows）。这是托管层唯一必须离开安全 API 的地方，约 100 行平台适配。

**实测收益（Windows / loopback / 512KB 帧，两轮）**：

| 方式 | p50 | p99 | 吞吐 |
|---|---|---|---|
| `RandomAccess.Read` + `Socket.Send` | 384–587 µs | 852–1260 µs | 801–1452 MB/s |
| `TransmitFile`（`bytesPerSend≥256K`） | **291–405 µs** | **582–1104 µs** | **1152–1764 MB/s** |
| `TransmitFile`（`bytesPerSend=0`，即系统默认） | 660–1200 µs | 1498–2203 µs | 411–653 MB/s |

**三条必须遵守的实现约束**：

1. **`bytesPerSend` 必须显式设 ≥256KB**（取 `min(帧大小, 256K)`）。传 `0` 会让内核按 ~64KB 分片，512KB 帧要切 8 次，**比不优化还慢 22%–113%**。256K 与 512K 的差别在噪声内，取 256K 是为了控制每连接的非分页池占用。
2. **不要照抄 Kestrel**。它的 `TransmitFile` 调用传的就是 `0`——Kestrel 发文文件时通常小于 64KB，不受影响；我们每帧 512KB，照抄就是负优化。
3. `TransmitFile` 从**当前文件指针**开始发，调用前要 `SetFilePointerEx`；socket 必须是阻塞模式，否则返回 `ERROR_IO_PENDING`。

详见 `docs/sendfile-bench.md`。

### 4.1 并发模型：零拷贝与异步天然冲突

`sendfile` / `TransmitFile` 是**同步系统调用**，没有"完成后通知"的语义（Windows 的 overlapped 版本除外）。而 .NET 的 socket 是 epoll / IOCP 驱动的异步模型。两者必须显式桥接。

| 形态 | Linux | Windows | 适用 |
|---|---|---|---|
| 阻塞 + 每连接一线程 | 可用 | 可用（同步 `TransmitFile`） | 连接数 < 100 |
| **非阻塞 + `EAGAIN` 退化** | **推荐** | 不适用（`TransmitFile` 无 `EAGAIN` 语义） | 通用 |
| `overlapped` + IOCP | 无对应物 | 可用，需 `ThreadPoolBoundHandle` | Windows 大并发 |

**Linux 方案（推荐）**：

```csharp
// 非阻塞 socket
while (left > 0)
{
    nint n = sendfile(fd, fileFd, ref off, left);
    if (n > 0) { left -= n; continue; }
    if (n < 0 && errno == EAGAIN)
    {
        // 发送缓冲满：剩余字节读进 ArrayPool 缓冲，交给 .NET 的异步发送
        // .NET 会正确处理 EPOLLOUT，不需要自己管 epoll
        var rest = rent(left);
        RandomAccess.Read(fh, rest, off);
        await socket.SendAsync(rest, SocketFlags.None);
        break;
    }
    if (n < 0 && errno == EINTR) continue;
    throw ...;
}
```

零拷贝覆盖绝大部分数据，退化路径只在发送缓冲满时触发（通常是每帧尾部几 KB）。**不需要自己写 epoll 循环**——退化的那部分交给 .NET。

> **这正是 `dotnet/runtime#47631` 想解决的**：把 `SocketAsyncEngine` 的 epoll/kqueue 等待能力从 `System.Net.Sockets` 抽出来，暴露成 `ThreadPool.RegisterFileDescriptorForPolling(fd, callback)`。有了它，`EAGAIN` 时可以把 fd 注册进去、等可写再重试 `sendfile`，**零拷贝 100% 保持**。但该 issue 2020 年开、至今 open，v1 不能依赖。
>
> 同一个 issue 里有人提议"干脆让 ThreadPool 适配 io_uring"——官方仍在 "wonder" 阶段。这也是 v1 不碰 io_uring 的又一个理由：**方向可能由官方统一，自己先写会白费。**

**背压下零拷贝会失效（必须防）**：慢消费者导致发送缓冲持续满，`sendfile` 持续 `EAGAIN`，退化路径持续触发——此时零拷贝覆盖率趋近 0，性能退回 V0 水平（1104 → 700 MB/s）。

| 平台 | 风险 | 防护 |
|---|---|---|
| Linux | 退化走 `SendAsync`，**不阻塞线程** | 可接受；只需限制在途字节 |
| Windows | 同步 `TransmitFile` **阻塞发送线程**，一个慢连接能卡住同线程上的其他连接 | 限制每线程连接数；对持续 `EAGAIN` 的连接降级到异步 `Send` |
| 通用 | 发送队列无限增长吃内存 | 每连接在途字节上限，超限断开或丢弃 |

**慢消费者不是边缘场景**——消费者积压、网络抖动、下游 GC 都会触发。这条必须在 Gate 2 的故障注入里覆盖。

**Windows 方案**：同步 `TransmitFile` 会阻塞调用线程直到发送完成。两个选择：

- **v1**：固定数量的发送线程，每线程处理一个连接的当前批次。连接数超过线程数时排队。**连接数上千时会成为瓶颈。**
- **v1.5**：`ThreadPoolBoundHandle.AllocateNativeOverlapped` + `TransmitFile` 的 overlapped 版本，完成回调走 IOCP。复杂度显著上升（`NativeOverlapped` 生命周期、handle 绑定），收益要到几千并发才显现。

> Kafka 的 Java 实现也是这个形状：在 selector 线程里同步调 `transferFrom`，返回 0 时退回普通 `send`。**零拷贝从来没有真正"异步"过。**

### 4.2 TLS 连接：零拷贝不可用

TLS 的 record 层在用户态（.NET → OpenSSL / SChannel），文件数据必须先到用户态加密。`sendfile` / `TransmitFile` 只搬运原始字节，**结构上用不了**。

实测（512KB 帧，明文 vs TLS）：

| 连接 | p50 | 吞吐 |
|---|---|---|
| 明文 `TransmitFile` | 468 µs | 1104 MB/s |
| TLS `Read + SslStream.Write` | **1808 µs（3.9×）** | **274 MB/s（0.25×）** |

代价不在 AES（512KB 的 AES-GCM 只需 100–170 µs），而在 **TLS record 上限 16KB**——512KB 必须切 32 个 record，每个都有自己的头和状态机。

**kTLS 不采用**，两条理由：

1. .NET 的 `SslStream` 不暴露 traffic key，无法配置 kTLS；要用就得放弃 `SslStream`、自己 P/Invoke OpenSSL，等于半个 TLS 栈。
2. 即使做了，**收益只有 7%**（netdevconf kTLS 论文：`SSL_write` 100 / `sendfile` 93 归一化 CPU 时间）。TLS 下瓶颈是加密，不是拷贝。

所以：**明文连接走零拷贝，TLS 连接走"读 → 加密 → 发"。两条路径在连接建立时确定，不可动态切换。**

### 4.3 数据面不建在 `IDuplexPipe` 抽象上

`Microsoft.AspNetCore.Connections` / BedrockFramework 那套抽象（`ConnectionContext` + `IDuplexPipe`）很优雅：连接就是对双工管道，中间件读写管道，传输可换（TCP / UDS / QUIC）。

**但它和零拷贝不可兼得。** 要发文件，你必须把文件内容写进 `PipeWriter`——一次拷贝，而且目标还是不连续的段。这正是我们实测 Pipe 大批慢 20% 的原因。

Kestrel 是个对照：它有 `SendFileAsync`，但那是 `IHttpResponseBodyFeature` 上的一条**独立旁路**，不是 Pipe 的能力。**零拷贝必须从框架抽象里开个后门。**

所以我们的数据面：

| 层 | 用什么 | 不用什么 |
|---|---|---|
| 连接管理 | 自己的 `IConnection`（持有 socket、状态机、发送队列） | `ConnectionContext` |
| 协议解析 | `SequenceReader` / `SpanReader` 直接读 socket 缓冲 | 中间件管道 |
| 文件发送 | `sendfile` / `TransmitFile` 直接写 fd | `PipeWriter` |

Bedrock 那套值得抄的是**接口形状**（监听器与连接分离、多传输切换），不是它的管道约束。

### 4.4 外部对照：Garnet 的网络层

微软自己的高性能 C# 服务器（Garnet，VLDB 2026 论文）做法如下：

| 维度 | Garnet | 我们 |
|---|---|---|
| 网络模型 | **`SocketAsyncEventArgs` + 完成回调** | 同步 `sendfile` + `EAGAIN` 退化 |
| 是否用 `System.IO.Pipelines` | **不用** | 数据面不用 |
| 接收缓冲 | **双缓冲**：`networkReceiveBuffer`（socket 直收）/ `transportReceiveBuffer`（应用读） | 直接读进目标缓冲 |
| TLS | **两块独立缓冲**，因为必须解密 | 独立路径（`Read` + `SslStream.Write`） |
| io_uring | **只在存储层**（Tsavorite `NativeStorageDevice`） | 未使用 |

三条结论与我们的判断同构：

1. **连微软的高性能服务器都不在数据面用 Pipe** —— 我们不是特例。
2. **Garnet 的双缓冲在无 TLS 时合并成同一块内存**（`transportReceiveBuffer = networkReceiveBuffer`），**有 TLS 时必须拆成两块**。这是"TLS 强制引入一次用户态中转"的另一个实例，和我们在发送侧测到的 3.9 倍延迟是同一个物理事实。
3. **Garnet 的 io_uring 在设备 IO，不在 socket** —— 印证了 io_uring 对网络不是必需品。

一处差异：Garnet 是 Redis 协议、小消息、数据在内存（Tsavorite），**根本没有"文件 → socket"的需求**，所以它不需要 sendfile。它是"网络层怎么组织"的证据，不是"要不要零拷贝"的证据。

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

---

## 12. 形态演进：连接数决定网络模型

吞吐和连接数是**两种不同的资源**。同一个模型不可能同时为"几百个大流量消费者"和"几十万轻客户端"优化。

**原则：在到达 L 档之前，不要预支 XL 档的复杂度。**

| 档位 | 连接数 | 网络模型 | 单连接吞吐（明文 512KB 帧） | 触发切换的信号 |
|---|---|---|---|---|
| **S / M** | < 500 | 同步 `sendfile`，一个发送线程处理一个连接的批次 | 1104 MB/s | — |
| **L** | 500 – 10k | 固定发送线程池 + 每连接发送队列 | 中 | 线程数逼近连接数，慢连接开始拖累邻居 |
| **XL** | > 10k | SAEA / 完成回调 + 固定大小预分配缓冲 | 低 | 每连接缓冲 × 连接数 撞内存预算 |

### 12.1 每连接的内存成本决定上限

XL 档的约束不是 CPU，是内存：

| 每连接 | 1 万连接 | 10 万连接 |
|---|---|---|
| 只存状态机 + 队列（~2 KB） | 20 MB | 200 MB |
| + 4 KB 接收缓冲 | 40 MB | 400 MB |
| **+ 64 KB 接收缓冲** | 640 MB | **6.4 GB** |

这就是 Garnet 必须把网络缓冲大小做成显式配置、并且用**受限固定缓冲池**（有硬上限、不做动态扩张）的原因。IoT 形态（几十万设备影子）会撞上同一道算术。

### 12.2 切换的代价：不是换函数，是换连接层

同步 `sendfile` 直接写 socket fd；SAEA 的模型是"填缓冲 → 提交 → 完成回调"。两者的**所有权、生命周期、背压位置**都不同。切换要重写连接状态机、发送队列、错误处理、超时。

判断标准提前定死：**连接数超过 10k，且每连接 64KB 缓冲撞到内存预算时**，才动这一刀。

### 12.3 Windows 侧：异步零拷贝要付 95 µs，S/M 档不值得

Windows 上 `Socket.SendPacketsAsync` + `SendPacketsElement(file, offset, count)` **本身就是异步零拷贝**：

- 底层是 Winsock 的 `TransmitPackets`，原生支持"文件 + 偏移 + 长度"
- 完成通知走 `SocketAsyncEventArgs.Completed`，**天然在 IOCP 上**
- 不需要 `ThreadPoolBoundHandle` + `NativeOverlapped`，也不需要 P/Invoke `TransmitFile`

**但实测它比同步慢约 20%**（512KB 帧，三轮）：

| 变体 | run1 | run2 | run3 |
|---|---|---|---|
| 同步 `TransmitFile` ps=256K | **396.5 µs** | **423.0 µs** | **388.0 µs** |
| `SendPacketsAsync` | 489.1 | 494.4 | 499.3 |
| 差 | +23% | +17% | **+29%** |

异步的 p50 **更稳定**（489/494/499 vs 388–423），说明多出来的是**固定成本**而非抖动——约 **95 µs/帧**，正好对应一次 IOCP 完成 → 线程池调度 → continuation 恢复。

**所以**：

| 档位 | 用哪个 | 理由 |
|---|---|---|
| **S / M** | 同步 `TransmitFile`（P/Invoke） | 快 20%；发送线程本来就被这批数据占着，异步换不来东西 |
| **L / XL** | `SendPacketsAsync`（BCL） | 95 µs 换"不阻塞线程"，在几千连接下是划算的；且方差更小、更可预测 |

`SendPacketsAsync` 的另外三个坑：

1. **`SendPacketsSendSize` 就是 `bytesPerSend`，默认 0（≈64KB），必须显式设 ≥256KB**——否则会重演负优化（慢 22%–113%）。
2. `SendPacketsFlags` 可加 `TransmitFileOptions.UseKernelApc`（MSDN 称其"can deliver significant performance benefits"，本次实测未单独区分）。
3. **Linux 上 `SendPacketsAsync` 是逐段写的**：dotnet/runtime#36951 的基准（25 × 36 字节）显示它比单缓冲慢 **37 倍**（42.7 µs vs 1.15 µs），且**不支持文件元素**。Linux 侧只能自己 P/Invoke `sendfile`。

### 12.4 三档选型对照

| | S / M | L | XL |
|---|---|---|---|
| 发送 | 同步 `sendfile` / `TransmitFile` | 线程池 + 每连接队列 | SAEA（Win）/ `sendfile` + epoll（Linux） |
| 接收 | `ReadExactly` 直落目标缓冲 | 同上 | Pipe + 固定段池（Garnet 双缓冲的形状） |
| 缓冲 | `ArrayPool` 按需 | 同上 | **固定大小预分配 + 硬上限** |
| 协议解析 | `SequenceReader` | 同上 | 同上 |
| 切换成本 | — | 小（加队列） | **大（重写连接层）** |

> 这张表是路线图，不是 V1 范围。**V1 只做 S/M**。把它写下来是为了在架构上留出接缝（`IConnection` 接口、`IDevice` 抽象），而不是现在就实现。
