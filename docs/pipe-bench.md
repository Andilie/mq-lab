# Pipe 收包路径实测（2026-12-06）

环境：Windows 10 / .NET 10.0.11 / 12 核 / loopback TCP / 收发同机

收端只做**分帧 + 计数**，不落盘——两个方案的下游工作完全相同，差异只来自收包与分帧机制。

## 一、两个方案

**ReadExactly（现状）**

```csharp
await s.ReadExactlyAsync(head.AsMemory(0, 4), ct);      // 第一次读：长度前缀
int len = BinaryPrimitives.ReadInt32LittleEndian(head);
await s.ReadExactlyAsync(buf.AsMemory(0, len), ct);     // 第二次读：正文
```

**Pipe**

```csharp
// pump 线程：socket → pipe.Writer（GetMemory / Advance / FlushAsync）
// 解析线程：ReadAsync → SequenceReader.TryReadLittleEndian → AdvanceTo
while (seen < count)
{
    var res = await reader.ReadAsync(ct);
    var sr = new SequenceReader<byte>(res.Buffer);
    while (sr.TryReadLittleEndian(out int len))
    {
        if (sr.Remaining < len) { sr.Rewind(4); break; }   // 残帧留在缓冲里
        sr.Advance(len);
        got += len; seen++;
    }
    reader.AdvanceTo(sr.Position, res.Buffer.End);         // 只消费整帧
}
```

Pipe 的 `MemoryPool<byte>` 用自写的 `FixedSegmentPool`：固定段大小、硬上限、不清零。

## 二、结果

| 负载 | 方案 | 帧/秒 | MB/s | 耗时 |
|---|---|---|---|---|
| **大批 512 KB × 1000** | ReadExactly | **2,895** | **1,447** | 0.35 s |
| 大批 512 KB × 1000 | Pipe | 2,313 | 1,157 | 0.43 s |
| **小帧 1 KB × 100000** | ReadExactly | 254,131 | 248 | 0.39 s |
| 小帧 1 KB × 100000 | **Pipe** | **1,043,106** | **1,019** | 0.10 s |

## 三、结论

### 1. 大批（512 KB 帧）：Pipe 慢 20%

原因不是拷贝——两个方案的拷贝次数相同（kernel → user 一次），**Pipe 多的是记账**：

- 每次接收要 `GetMemory` / `Advance` / `FlushAsync` 三步
- 一帧跨 2 个段时，解析侧被唤醒 2 次
- 每次唤醒都要构 `SequenceReader` + `AdvanceTo`

而 `ReadExactlyAsync` 直接把字节读进最终缓冲，**没有任何中间状态**。对于"长度已知"的帧，它已经是理论最短路径。

**修正我之前的说法**：Pipe 消掉的是"把多段拼成一段"的拷贝。当数据本来就连续、只是要分帧时，**这个拷贝根本不存在**，所以 Pipe 没有可省的东西。

### 2. 小帧（1 KB）：Pipe 快 4.1 倍

| | 系统调用次数（10 万帧） |
|---|---|
| ReadExactly（每帧两次读） | **200,000** |
| Pipe（64 KB 段，一次读送 64 帧） | **约 1,562** |

**128 倍的 syscall 差距**，换来 4.1 倍吞吐。这里 Pipe 是压倒性优势，而且没有任何手写方案能轻松追上——那正是 Pipe 存在的理由。

### 3. 大批那一档可能已到 loopback 上限

1,447 MB/s 和 1,157 MB/s 都在 1–1.5 GB/s 区间。同机 512 KB 内存拷贝实测是 **27 GB/s**（19 µs），所以 loopback 的瓶颈不在内存带宽，在 socket 路径本身（两次拷贝 + syscall + 调度）。

**这意味着大批那 20% 的差距可能部分是流水线效率而非拷贝数**，真实网卡上会变。但"Pipe 不可能比 ReadExactly 更快"这个结论成立——因为 ReadExactly 就是最短路径。

## 四、对架构的映射

| 路径 | 结论 | 理由 |
|---|---|---|
| **Produce（客户端 → leader）** | **ReadExactly 直接读进日志目标区** | 大批、长度已知、最短路径 |
| Fetch 请求、元数据请求、心跳 | Pipe 或普通读都行 | 量小，不构成瓶颈 |
| **多请求/包的高并发网关** | **Pipe** | 4.1 倍，syscall 摊薄 |
| 复制（leader → follower） | 发送方向，与本文无关 | 归 sendfile / 批量发送 |

**所以之前"用 Pipe 重写收包路径省 90 µs"的判断是错的。** 收包路径该做的不是换 Pipe，而是**把 socket 读直接落进日志的目标区域**——那才真的消掉一次拷贝，而 Pipe 消不掉。

## 五、边界

- 单次运行，绝对值看量级
- 收发同机，loopback 带宽上限约 1.4 GB/s，真实网卡会变
- 未测 `ReadAtLeastAsync` 优化（等整帧到齐再唤醒），可能收回大批档的部分差距
- 未测 Pipe 的背压路径（`PauseWriterThreshold` 触发时的行为）
- 段大小对结果敏感：大帧用大段（512 KB），小帧用小段（64 KB）。**段大小配错会让 Pipe 明显变差。**
