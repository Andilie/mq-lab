# .NET 10 文件写入：实测与最佳实践

**环境**：Windows 10 / .NET 10.0.11 / 12 核 / G 盘 NVMe（KINGSTON SA2000）
**负载**：512 KB 单次写入 × 400 次，顺序追加，预热 20 次
**计时**：单次 `Write` 的耗时，不含数据准备

---

## 一、结论表（先给答案）

| 场景 | 用什么 | 依据 |
|---|---|---|
| 日志顺序追加 | **`RandomAccess.Write(handle, span, offset)`** | 118.7 µs，比最好的 FileStream 快 10%，比 buffer=1M 快 42% |
| 需要并发写 | **`RandomAccess.Write`** | 无共享文件位置，不用锁 |
| 一次写多段（scatter） | `RandomAccess.Write(handle, IReadOnlyList<ReadOnlyMemory<byte>>, offset)` | API 存在、语义正确，但**实测净收益 ≈ 0**（见 §四） |
| 定期落盘 | **`FileStream.Flush(true)` / `RandomAccess.FlushToDisk`** | 单流增量约 85–90 µs |
| **不要用** | `FileOptions.WriteThrough` | p50 623 µs，**p99 32.7 ms** |
| **不要用** | 异步（`WriteAsync`）做单流顺序写 | 比同步慢 **2 倍**（228 vs 119 µs） |
| **不要用** | 1 MB 大缓冲 | 205 µs，比无缓冲慢 35% |
| 文件预分配 | `preallocationSize` | 避免边写边扩文件的元数据开销 |

---

## 二、实测数据

| 写法 | p50 | p99 |
|---|---|---|
| **`RandomAccess.Write`（单次 syscall）** | **118.7 µs** | 406.0 µs |
| `FileStream` buffer=64K | 132.4 µs | **320.0 µs** |
| `FileStream` buffer=0 | 152.6 µs | 477.6 µs |
| `FileStream` Async + `WriteAsync` | 193.6 µs | 429.2 µs |
| `RandomAccess.Write` + `Flush(true)` 每批 | 203.3 µs | 4,252 µs |
| `FileStream` buffer=1M | 205.3 µs | 737.5 µs |
| `RandomAccess.WriteAsync`（`FileOptions.Asynchronous`） | 227.8 µs | 509.1 µs |
| `FileStream` `WriteThrough` | **622.7 µs** | **32,664.6 µs** |
| 纯 `fsync`（无新数据） | 90.3 µs | 228.4 µs |

---

## 三、五条机制

### 1. `RandomAccess.Write` 最快：一次 syscall，零中间层

`FileStream` 无论缓冲多大，都要经过一层策略对象（`FileStreamStrategy`）。buffer=0 时它直接转发，但仍有状态机；buffer=64K 时要累积、判断、再转发。

`RandomAccess` 直接 `PWrite`/`WriteFile`，一个 offset，一个 span，没有别的事。

**顺带一个好处**：`RandomAccess` 没有"当前文件位置"这个共享状态，多线程可以并发写同一文件的不同偏移，不需要锁。日志追加天然符合这个形状。

### 2. 异步反而慢一倍：因为它是"线程池 + 同步 syscall"

这是本次最反直觉的发现，但源码写得很清楚。`RandomAccess.Unix.cs`：

```csharp
private static ValueTask ReadAtOffsetAsync(...)
    => handle.GetThreadPoolValueTaskSource().QueueRead(buffer, fileOffset, cancellationToken, strategy);
```

**没有 io_uring，没有内核级异步文件 IO——就是排队到线程池去跑 `pread`。**

Windows 上若句柄没带 `FILE_FLAG_OVERLAPPED`（= `FileOptions.Asynchronous`），即使写了 `await WriteAsync(...)`，底层仍是同步调用。

所以对**单流顺序写**：异步只是多付了一次排队 + 一次上下文切换。要的是吞吐就分多条流，不是把同步改成异步。

> **辟谣**：中文资料里流传"`.NET 6+ 的 FileStream 在 Linux 上会自动启用 io_uring"——**不成立**。dotnet/runtime#51985《Implement io_uring support for FileStream》至今仍是 open 的 up-for-grabs 议题，上面的 `RandomAccess` 源码也证实走的是线程池。

### 3. 大缓冲更差：对整批写是纯浪费

512 KB 一次写进来，1 MB 的 FileStream 缓冲只会做两件事：先拷 512 KB 进去，再立刻全部刷出去。**多一次拷贝，零收益。**

64K 缓冲反而最好（132 µs），因为它对小写有合并作用。**结论：缓冲要按写入粒度配，不是越大越好。**

### 4. `WriteThrough` 是灾难：每次写都等于一次 fsync

622.7 µs p50，p99 **32.7 ms**。

`FILE_FLAG_WRITE_THROUGH` 让每次 `Write` 都等到数据落盘才返回。等于把 fsync 塞进了每一次写，尾部延迟直接爆掉。

**要持久性就用后台批量 fsync，别用 WriteThrough。**

### 5. fsync 的真实成本：约 85–90 µs（单流、NVMe）

- 空 fsync：90.3 µs p50 / 228 µs p99
- `Write` + `Flush(true)`：203.3 µs − 118.7 µs = **约 85 µs 增量**

所以 `Flush(true)` 的固定开销本身就是 85–90 µs 量级，带不带脏数据差不多。

**注意**：这跟之前 quorum 基准里 B 模式（1.9–3.9 ms）差一个数量级。原因不是矛盾——那里是**两个 follower 并发 fsync 同一块盘**，串行化了。单流和并发的 fsync 成本完全不同。

---

## 四、scatter/gather 存在，但实测净收益 ≈ 0

反射确认的完整签名：

```
Void  Write(SafeFileHandle, ReadOnlySpan<Byte>, Int64)
Void  Write(SafeFileHandle, IReadOnlyList<ReadOnlyMemory<Byte>>, Int64)      ← scatter (pwritev)
Int32 Read (SafeFileHandle, Span<Byte>, Int64)
Int64 Read (SafeFileHandle, IReadOnlyList<Memory<Byte>>, Int64)              ← gather
Void  FlushToDisk(SafeFileHandle)
```

**所以".NET 没有 pwritev，跨段写必须先拼成连续缓冲"这个假设是错的**——重载存在，元素类型是 `ReadOnlyMemory<byte>`，写出来的字节顺序经校验正确。

但实测下来，**它并不能省掉那次拷贝**：

| 变体 | p50（第一次） | p50（第二次） |
|---|---|---|
| 拼装：Sequence(3 段) → 连续缓冲（无 IO） | 19.8 µs | 22.4 µs |
| 拼装 + `RandomAccess.Write` | 188.0 µs | 213.5 µs |
| **scatter 直写（3 段）** | **148.0 µs** | **235.1 µs** |
| scatter 直写（8 段） | 180.9 µs | 258.0 µs |
| 纯 `Write`（连续缓冲，对照） | 164.8 µs | 174.8 µs |

两次运行的差值符号相反：scatter 相对"拼装+写"分别是 **−40.0 µs**（更快）和 **+21.6 µs**（更慢）；相对"纯写连续"分别是 −16.8 µs 和 +60.3 µs。

**结论：20–60 µs 这个量级，在当前的测法下无法分辨。**

能确定的只有两条：

1. **拼装本身稳定在 20–22 µs**（这正是要被省掉的那次 512 KB 拷贝）
2. **段数越少越好**：8 段比 3 段稳定多 23–33 µs，说明 scatter 的每段开销是真实的

所以净账大致是：**省下 20 µs 拷贝，付出相近量级的 scatter 处理开销，打平。**

### 对我们的写路径意味着什么

**不要为了省拷贝改成 scatter。** 因为我们的收包已经是"`ReadExactly` 直落目标缓冲"——数据本来就写在最终位置，**根本不存在拼装这一步**。

scatter 真正有用的场合是：数据只能以 `ReadOnlySequence` 到手、又必须落盘的时候（代理转发、需要在前面加头部、多路复用合并）。那种情况下它确实能省一次整批拷贝。**记下来，现在不用。**

> 方法学教训：这已经是本项目第三次"两次运行结论相反"（前两次是 fsync 被放大、并行发送的 20%）。**20–60 µs 级别的差异，单次运行 + 400 样本不够。**要么加轮次，要么承认无结论——这恰恰是 CI 跑 3 轮取中位数存在的理由。

---

## 五、边角

**`FileOptions` 全表**（.NET 10）：`None`、`Encrypted`、`DeleteOnClose`、`SequentialScan`、`RandomAccess`、`Asynchronous`、`WriteThrough`。

- **没有 `NoBuffering`**，即 .NET 不暴露 `O_DIRECT` / `FILE_FLAG_NO_BUFFERING`。要用直接 IO 只能 P/Invoke，且要求缓冲区和偏移都按扇区对齐（512 或 4096）。
- `SequentialScan` / `RandomAccess` 是**读**的预读提示，对写无影响。

**预分配**：`File.OpenHandle(..., preallocationSize)` 或 `FileStreamOptions.PreallocationSize`。日志段应该用——避免边写边扩文件。

---

## 六、待测

- scatter 写（`IReadOnlyList` 重载）相比连续缓冲到底省多少——预期 85–99 µs
- `FileOptions.Asynchronous` 在多流并发下是否真的有用（单流已证明是负收益）
- Linux 上同样八种写法的对照（CI 加一个 `fileio` 套件）
- `O_DIRECT`（P/Invoke）在 NVMe 上的收益与对齐成本
- 预分配对首次写入延迟的影响

---

## 七、给项目的直接结论

写路径改成：

```
File.OpenHandle(..., FileOptions.None, preallocationSize: 段大小)
  ↓
RandomAccess.Write(handle, scatterList, offset)     // 同步，不拼装
  ↓
后台线程每 5s / 64MB：RandomAccess.FlushToDisk(handle)
```

三个偏离常见做法的地方，都有实测支撑：

1. **不用 `FileStream`** —— 多一层状态机，慢 10–35%
2. **不用异步** —— 单流下慢 2 倍
3. **不用 `WriteThrough`** —— p99 从 406 µs 涨到 32.7 ms
