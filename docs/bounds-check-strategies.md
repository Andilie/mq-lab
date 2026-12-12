# Kafka Reader 边界检查：四策略对比

日期：2026-12-10　基准：`experiments/dotnet/wirespike/perf/BoundsBench.cs`（结果表同目录）

> 一页结论：**删掉冗余的第二层检查，省 29%；上 Unsafe 再省 20%，但代价是把安全性押在"入口校验一定对"上。**
> 已采用策略②。

---

## 问题

协议解析的热路径上，每个字段读都要防"损坏帧 / 恶意长度"。原实现做了三层：

```csharp
Ensure(2);                                          // ① 显式检查
BinaryPrimitives.ReadInt16BigEndian(Span);           // ② Span property 重新构造 _buffer.AsSpan(_pos,...)
                                                    // ③ ReadInt16BigEndian 内部自带 Span 边界检查
```

`ReadOnlySpan<T>` 索引**自带边界检查**——① 是冗余的第二层，② 每次读都重新构造 span 也是浪费。

## 四种策略（同一循环：8 × (i16 + i32)，256B 缓冲）

| # | 策略 | 核心代码 | Mean | 相对 | 分配 |
|---:|---|---|---:|---:|---:|
| ① | 双重检查（原实现） | `Ensure(n)` + `Span` property 每次 `AsSpan` | 13.57 ns | 1.00 | 0 B |
| ② | **缓存 span，只靠 Span 检查** | `ReadOnlySpan<byte> _s; v = Read(_s); _s = _s[n..];` | **9.68 ns** | **0.71** | 0 B |
| ③ | 缓存 span + 显式 Ensure | ② 之外每次 `if (n > _s.Length) throw` | 10.68 ns | 0.79 | 0 B |
| ④ | 入口校验一次 + Unsafe | `Unsafe.ReadUnaligned` + `Unsafe.Add(ref start, _p)` | 6.89 ns | **0.51** | 0 B |

环境：i7-8750H @ 2.20GHz，.NET 10.0.11，BenchmarkDotNet 0.15.8 ShortRun（3 warmup × 5 iter）。
数字在不同 run 间有 ±1 ns 漂移，比例稳定。

## 分析

- **① → ②（−29%）**：两份收益叠加——去掉冗余 `Ensure`（Span 自带检查已够）+ 不再每次构造 span。
  这是"免费"的优化：不改变安全性，只删重复工作。
- **② → ③（+10% 变慢）**：显式 Ensure 的价值只在**异常消息更可读**；热路径上它是纯成本。
  更好的做法是把异常转换挪到顶层 catch（见下）。
- **② → ④（−29%）**：Unsafe 是真正的零检查，但要求"入口已确认整帧长度 ≥ 所有字段总长"，
  且**任何一处新的变长字段读取、任何一次入口校验遗漏，都会变成越界读内存**——不是抛异常，
  是静默读错数据。协议层还在迭代时不值得。

## 采用方案（② + 顶层异常转换）

`KafkaReader` 里：

- 缓存 `ReadOnlySpan<byte> _span` 字段，每次读 `_span = _span[n..]`，靠 Span 自带检查
- 固定宽度读（`ReadI16/I32/I64/U8`）**不再调 Ensure**
- 只有"推进游标但不触碰 span"的操作（`Skip` / `ReadBytesMemory` / `ReadString`）保留 `Ensure`

`Broker` 顶层 catch 一次转换，保住"损坏帧报可读错误"的语义：

```csharp
catch (ArgumentOutOfRangeException e)
{
    Console.Error.WriteLine($"[spike] api={apiKey} FRAME UNDERFLOW: {e.Message}");
}
```

异常路径零成本，热路径最快，差分测试仍能归因。

**踩过的坑**：`_span` 已是"剩余部分"视图，`Remaining` 只能是 `_span.Length`。
若写成 `_span.Length - _pos`（`_pos` 是绝对位置）会 double counting，报 `remaining=-15` 的假越界。

## 何时该重新评估④

满足全部条件才上 Unsafe：

1. 协议层版本矩阵稳定（新增字段都经过 conformance 测试）
2. 入口有集中式 `IsOutsideAdvertised` 式的帧长校验，且覆盖所有变长字段
3. 有 fuzz / DST 能证明"任何畸形帧都在入口被拒"
4. 基准显示解析确实是瓶颈（目前 parse 只 ~76–80 ns，不是）

在那之前，② 是收益/风险的最佳点。

## 复跑

```bash
cd experiments/dotnet/wirespike/perf
dotnet run -c Release -- --filter '*BoundsBench*' --job short
```
