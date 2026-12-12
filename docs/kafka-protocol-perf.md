# KafkaProtocol 性能实测（测真实代码）

日期：2026-12-10　工具：BenchmarkDotNet 0.15.8，ShortRun（3 warmup × 5 iteration）

> **基准直接链接 spike 的 `KafkaCodec.cs` / `KafkaProtocol.cs`**（见 perf csproj），
> 测的是 `ProduceRequestV0.Read(ref KafkaReader)` 真实实现，不是照着重写的简化版。
> 之前那版基准自带一套重写 DTO——已删除，数据作废（会与生产代码漂移）。

## 1. 测什么

同一份 Kafka ProduceRequest v0 字节流（1 topic / 1 partition / N KB batch），三个维度：

- **payload 大小**：1 KB（v1 设计点）与 16 KB（v0.2 复制链设计点）
- **存不存**：真实 parse 零拷贝 vs parse 后 `Records.ToArray()`（spike 存 `MemoryLog` 的实际动作）
- **边界检查策略**：四种 Reader 实现的对照（`BoundsBench.cs`）

## 2. 结果

环境：i7-8750H @ 2.20GHz（Coffee Lake，6 核 12 线程），.NET 10.0.11，x64 RyuJIT。

### 2.1 真实 parse（关键表）

| 设计 | 1 KB | 16 KB |
|---|---:|---:|
| **真实 parse（零拷贝，带边界检查）** | **80.5 ns / 128 B** | **75.8 ns / 128 B** |
| parse + 存前拷一次 | 174.3 ns / 1,176 B | **1,446.4 ns / 16,536 B** |
| 倍数 | 2.2× | **19.1×** |

**最重要的一行**：parse 耗时和分配**与 payload 大小无关**（都是 ~76–80 ns / 128 B）——
因为 `ReadOnlyMemory<byte>` 只切指针，不读内容。而拷贝线性增长：16 KB 时慢 19 倍、
多分配 129 倍。这比固定 1 KB 的对照更能说明零拷贝的价值所在。

### 2.2 边界检查的四种实现（`BoundsBench.cs`，读 4×i16 + 4×i32）

四策略对照（13.57 / 9.68 / 10.68 / 6.89 ns，相对 1.00 / 0.71 / 0.79 / 0.51）
**已整理成独立一页**：`docs/bounds-check-strategies.md`（含代码、取舍分析、何时上 Unsafe）。
**已采纳 ② 缓存 span + 只靠 Span 自带检查**。真实 Reader 的边际成本（读 4 字段 vs 8 字段）
从优化前 12.72 / 23.94 ns 降到 **1.49 / 3.79 ns**（约 0.4 ns/字段，8× 改善）。

### 2.3 为什么原实现慢：双重检查

原 `KafkaReader` 每次读做两件事：

```csharp
Ensure(2);                                              // ① 显式检查
var v = BinaryPrimitives.ReadInt16BigEndian(Span);       // ② Span property 重新构造 _buffer.AsSpan(_pos,...)
                                                        // ③ ReadInt16BigEndian 内部还有 Span 边界检查
```

`ReadOnlySpan<T>` 的索引/Slice **自带边界检查**，显式 `Ensure` 是冗余的第二层；
`Span` property 每次重新构造又是浪费。改为：

- 缓存 `ReadOnlySpan<byte> _span` 字段，每次读 `_span = _span[n..]`（Span 自带检查）
- 去掉固定宽度读取的 `Ensure`；只在"推进游标但不触碰 span"的操作（`Skip` / `ReadBytesMemory` / `ReadString`）保留
- **异常语义在 Broker 顶层 catch 一次转换**：`ArgumentOutOfRangeException` → 日志标记 `FRAME UNDERFLOW`
  ——异常路径零成本，热路径最快，差分测试仍可读

注意一个踩过的坑：`_span` 已是"剩余部分"视图，`Remaining` 只能是 `_span.Length`；
若写成 `_span.Length - _pos`（`_pos` 是绝对位置）会 double counting，导致 `remaining=-15` 的假越界。

## 3. 结论

**1. 减少边界检查损耗的正确顺序**：先删冗余检查（省 30%），再考虑 Unsafe（再省 27%）。
Unsafe 版本（④）虽最快，但要求入口一次性校验整帧且全程信任——协议层成熟前不值得。
当前 ② 在"零分配 + 自带检查 + 顶层异常转换"下已经足够。

**2. 零拷贝是否值得做，取决于数据要活多久。**

- parse 阶段（零拷贝）：~76–80 ns / 128 B，**与 batch 大小无关**
- 存日志阶段（拷一次）：1 KB 时 +94 ns，16 KB 时 +1,371 ns——**随 payload 线性增长**

spike 的 `MemoryLog` 要留数据到 Fetch，所以拷贝躲不掉。在"接收缓冲不池化 + 数据要异步留存"
的链路里，parse 阶段的零拷贝是**账面优化**——拷一次省不掉，只是从 parse 挪到 store。
要端到端拿真收益，必须让切片从接收缓冲一路活到**落盘/复制完成**。

**3. 基准规模越大，结论越尖锐。** 1 KB 差 2.2×，16 KB 差 19.1×。

**4. 类型形态（record vs class）不是瓶颈。** 早前重写基准测过 record struct 比 sealed class
快 10–20%，但主体开销在数组和 string。真实 parse 只剩 128 B 分配，
正是零拷贝 + 值类型 DTO + 缓存 span 的功劳。class vs record 是风格差异，不当架构论据。

## 4. 对 Gate 1 的影响

协议层必须做的，是**整条存储链路的零拷贝设计**，不是一个 DTO 字段：

1. 接收侧用池化 buffer（`ArrayPool<byte>` / `IMemoryOwner<byte>`）
2. `ProduceRequestV0.Records` 的 `ReadOnlyMemory<byte>` 切片一路传到段格式写入
3. `AppendAsync` 接受"借来的内存"语义，写完后才允许归还
4. finally 的归还时机必须在所有异步消费者完成之后
5. Reader 采用缓存 span + Span 自带检查 + 顶层异常转换的模式（本轮已验证省 30%）

如果存储仍需要自己持有副本（如 spike 的 `MemoryLog`），就老实接受 2.2× / 19.1× 的拷贝成本，
别假装零拷贝——这正是 spike 现在做的。

## 5. 复跑

```bash
cd experiments/dotnet/wirespike/perf
dotnet run -c Release -- --filter '*' --job short
```

结果表在 `BenchmarkDotNet.Artifacts/results/`；本目录附 `*-report-github.md`。
基准通过 `<Compile Include="../KafkaCodec.cs" />` 链接真实源码——改 spike 即改基准，无第二份实现。
`BoundsBench.cs` 是唯一"自带实现"的基准——因为它测的就是不同 Reader 策略本身。
