# 缓冲区与内存池实测（2026-12-06）

环境：Windows 10 / .NET 10.0.11 / 12 核 / G 盘 NVMe / 512 KB 缓冲（= 一批 512 × 1KB 消息）

## 一、方法学修正：v1 的对比是无效的

第一版每个方案只写 `buf[0] = 1`，**只碰 1 个字节**。这造成两侧工作量不同，且偏向池化：

| | `new byte[512KB]` | 池化方案 |
|---|---|---|
| 512 KB 清零 | 有（构造即清零） | 无 |
| 页触碰 | 全部 512 KB | 只有第 1 字节 |
| 缺页 | 全部 | 无 |

所以 v1 的 22.7 µs vs 0.5 µs 不可比。v2 让**每个方案都通过 `Span` 完整搬运 512 KB**。

## 二、结果（都含 512 KB Span 拷贝）

| 方案 | ns/op | B/op | gen2（每 1000 次） |
|---|---|---|---|
| 纯 Span 拷贝（目标预分配，无租用） | 19,062 | 0 | 0 |
| ArrayPool + Span 拷贝 | 20,014 | 0 | 0 |
| ArrayPool + Span **Clear**（只写不读） | 11,258 | 0 | 0 |
| MemoryPool.Shared + Span 拷贝 | 19,561 | 24 | 0 |
| CommunityToolkit SpanOwner + Span 拷贝 | 19,858 | 0 | 0 |
| CommunityToolkit MemoryOwner + Span 拷贝 | 22,957 | 40 | 0 |
| DotNext MemoryOwner（struct，直用）+ Span 拷贝 | 23,688 | 0 | 0 |
| **new byte[512KB] + Span 拷贝** | **115,126** | **524,312** | **138** |

## 三、三条结论

### 1. 分配是唯一的真成本，池选型只是噪声

- `new byte[]` 比池化慢 **95 µs**，并且 1000 次分配触发 **138 次 Gen2**（每 7 批一次）
- 池化方案之间最多差 5 µs，前四个（纯拷贝 / ArrayPool / MemoryPool / CT SpanOwner）在噪声内

**按 200 批/秒换算：`new byte[]` 会造成 28 次 Gen2/秒——这不是微优化，是 p99 杀手。**

### 2. 512 KB 拷贝只要 19 µs，占 1.41 ms 批预算的 1.3%

这条同时推翻了 transportbench 里的一个归因：那边测到 `Assemble`（Sequence → 连续缓冲）是 **84 µs**，同一份拷贝在无并发时只有 **19 µs**。

差距来源：transportbench 里拷贝刚结束，`Socket.Send` 立刻从同一块缓冲读走，**缓存争用让拷贝慢了 4.4 倍**。

影响：架构文档里"leader CPU 占 7%"是**高估**，网络那 49% 是**低估**。方向不变——瓶颈在网络与 follower 落盘。

### 3. Span 的真实收益

```
Span.Fill 512KB          35,994 ns   14.6 GB/s
逐字节循环（带边界检查）  170,423 ns    3.1 GB/s
```

**4.7 倍。** 但要清零时用 `Clear()` 而不是 `Fill(0)`：`Clear` 走 memset 特化路径，实测 11.3 µs（46 GB/s），比 `Fill` 快 3 倍。

## 四、`MemoryPool<T>` 的结构性成本

`MemoryPool<T>.Rent` 返回 `IMemoryOwner<T>`——**接口**。任何 struct/ref struct 实现（DotNext `MemoryOwner<T>`、CT `SpanOwner<T>`）一旦交给接口就被装箱，零分配失效。

实测印证：`MemoryPool<byte>.Shared` 24 B/rent，CT `MemoryOwner` 40 B/rent，而 struct 直用是 0 B/rent。

**推论（未实测）**：给 `PipeOptions` 传什么池，对分配量没有影响——那 24 B 是接口边界的固定税。

## 五、选型

| 位置 | 用什么 | 依据 |
|---|---|---|
| 热路径缓冲 | `ArrayPool<byte>.Shared` | 0 B/op，512 KB 与 8 MB 都精确复用，无桶位浪费 |
| 需要 ref struct 时 | CommunityToolkit `SpanOwner<byte>` | 19.9 µs，0 B/op |
| Pipe 的段池 | 自写 `FixedSegmentPool`（约 40 行） | 固定段大小、硬上限、不清零 |
| **禁用** | `new byte[]` 每批分配 | 115 µs + Gen2 风暴 |

自写段池不是为了省那 24 字节，是为了三件 `MemoryPool<byte>.Shared` 给不了的事：固定段大小、硬上限（`Shared` 会在 Gen2 压力下 trimming）、不清零。

## 六、附：DotNext 6.15.0 实际 API 面（反射验证）

| 类型 | 形状 | 关键构造 |
|---|---|---|
| `SpanOwner<T>` | **ref struct** | `(int minBufferSize, bool exactSize = …)`、`(MemoryPool<T>, int, bool)` |
| `MemoryOwner<T>` | **struct** | `(ArrayPool<T>, int)`、`(MemoryPool<T>, int = …)`、`(T[], int)` |
| `SpanReader<T>` | ref struct | `(ReadOnlySpan<T>)` |
| `SpanWriter<T>` | ref struct | `(Span<T>)` |
| `BufferWriterSlim<T>` | ref struct | 有 `TryDetachBuffer` / `DetachOrCopyBuffer` |
| `PoolingArrayBufferWriter<T>` | class | 有 `DetachBuffer` |

**`MemoryRental<T>` 在 6.15.0 已不存在** —— 2.x 的 `MemoryRental` 改名为 `SpanOwner`（文档摘要一字不差，API 形状一致：ref struct + `Dispose`）。

**注意**：`SequenceReader`、`SequenceBuilder`、`UnmanagedMemoryPool`、`ByteBuffer`、`CharBuffer` **不在 `DotNext` 包内**，尽管官方文档把它们列在 `DotNext.Buffers` 命名空间下。文档站覆盖的是整个解决方案，不是单个包。

`System.Buffers.SequenceReader<T>` **BCL 自带**，解析层零外部依赖即可完成。

## 七、未验证

- 多线程并发租用下的池竞争（当前单线程）
- 长时间运行的 LOH 碎片（需数小时压测）
- `Pipe` + 固定段池在真实收包路径上的表现（见 `pipe-bench.md`）
