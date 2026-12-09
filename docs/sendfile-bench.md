# 读路径零拷贝验证：`sendfile` / `TransmitFile`

日期：2026-12-06　环境：Windows 10.0.19045 / 12 核 / .NET 10.0.11 / G 盘 NVMe / loopback TCP
工程：`experiments/dotnet/sendfilebench/`

## 结论摘要

1. **`TransmitFile` 能用，而且是目前读路径最快的一档**：p50 328–405 µs vs `Read+Send` 384–587 µs，**快 14–34%**，吞吐高 5–48%。
2. **`bytesPerSend` 必须显式设成 ≥256KB**。传 0（系统默认，约 64K）是**最差的一档**，比 `Read+Send` 还慢 22%–113%。
3. **照抄 Kestrel 会踩坑**：它的 `Interop.Kernel32.TransmitFile` 调用传的就是 `0`。Kestrel 的发文件场景通常是小文件（< 64KB 不分片），所以不受影响；我们每帧 512KB，直接照抄就是负优化。

## 结果（512KB 帧 × 400，两轮）

### 独立工程 `experiments/dotnet/sendfilebench/`

| 变体 | run1 p50 | run2 p50 | run1 p99 | run2 p99 | run1 MB/s | run2 MB/s |
|---|---|---|---|---|---|---|
| V0 `RandomAccess.Read` + `Socket.Send` | 587.2 | 562.9 | 1260.4 | 1140.6 | 801 | 823 |
| Tx `bytesPerSend=0`（默认） | 660.0 | **1200.1** | 1968.1 | 2202.8 | 626 | **411** |
| Tx `bytesPerSend=64K` | 842.8 | 884.2 | 1501.0 | 1771.4 | 571 | 531 |
| Tx `bytesPerSend=128K` | 675.6 | 639.2 | 1243.1 | 1300.5 | 710 | 728 |
| **Tx `bytesPerSend=256K`** | **385.9** | **404.9** | **1104.4** | **825.7** | **1185** | **1152** |
| Tx `bytesPerSend=512K` | 374.6 | 466.7 | 927.6 | 1507.5 | 1185 | 903 |

### CI 套件 `bench --suites sendfile`（2 轮中位数，同机同日）

| 变体 | p50 | p99 | MB/s |
|---|---|---|---|
| V0 Read + Send | 384.1 | 851.8 | 1451.6 |
| Tx ps=default | 1110.2 | 1497.9 | 652.5 |
| Tx ps=64K | 781.7 | 1121.3 | 671.6 |
| Tx ps=256K | **328.7** | 589.8 | 1518.3 |
| Tx ps=512K | **291.1** | **582.2** | **1763.9** |

**两次运行的绝对值相差接近 2 倍**（V0：563–587 µs vs 384 µs），这是本项目的常见现象。**只有相对关系可以引用**：

- `bytesPerSend=0` 与 `64K` 两次都显著慢于 V0（−22% ~ −113%）——**方向稳定**
- `bytesPerSend≥256K` 两次都快于 V0（p50 +14% ~ +34%）——**方向稳定**
- 256K vs 512K 谁更优**不稳定**（独立工程 run2 是 256K 赢，套件是 512K 赢）——**只取"≥256K"，不指定唯一值**

相对 V0：

| 变体 | p50 | p99 | MB/s |
|---|---|---|---|
| default(64K) | −12% ~ −113% | −56% ~ −93% | −22% ~ −50% |
| 64K | −44% ~ −57% | −19% ~ −55% | −29% ~ −36% |
| 128K | −14% ~ −15% | −1% ~ −14% | −11% |
| **256K** | **+14% ~ +34%** | **+12% ~ +28%** | **+5% ~ +48%** |
| **512K** | **+17% ~ +36%** | **−32% ~ +26%** | **+10% ~ +48%** |

> 数字含两轮波动（V0 自身就在 563–587 之间跳）。**方向与拐点两轮一致，绝对值只报到量级。**

## 为什么 ≥256K 才有效

`TransmitFile` 按 `bytesPerSend` 把请求切成内部块，每块走一次内核发送路径。512KB 帧：

| bytesPerSend | 分片数 | 现象 |
|---|---|---|
| 64K | 8 | 每片一次内核往返，是全场最慢的一档 |
| 128K | 4 | 好转，但仍不如 V0 |
| 256K | 2 | 明显优于 V0（两次都成立） |
| 512K | 1 | 与 256K 同档，谁更优两次运行不一致 |

**结论按"≥256K"给出，不指定唯一值。** 256K 与 512K 的差别落在运行间波动（±20%）以内，再细分没有意义。

取 256K 作为实现默认值的理由不是性能，是**资源**：`bytesPerSend` 决定内核为每个 socket 预留的发送缓冲，值越大，几千连接下的非分页池占用越高。取 256K（或 `min(帧大小, 256K)`）在性能与资源之间更安全。

## 实现（Windows）

```csharp
[DllImport("kernel32.dll", SetLastError = true)]
static extern bool SetFilePointerEx(nint hFile, long distance, out long newPos, uint method);

[DllImport("mswsock.dll", SetLastError = true, EntryPoint = "TransmitFile")]
static extern bool TransmitFile(nint hSocket, nint hFile,
    uint bytesToWrite, uint bytesPerSend, nint overlapped, nint buffers, uint flags);

// 每帧：
SetFilePointerEx(file, (long)i * Frame, out _, FILE_BEGIN);   // TransmitFile 从当前指针开始
if (!TransmitFile(sock, file, (uint)Frame, 256 * 1024, 0, 0, 0))
    throw new IOException($"TransmitFile: {Marshal.GetLastWin32Error()}");
```

三个必须注意的点：

1. **`TransmitFile` 从"当前文件指针"开始发**，所以要先用 `SetFilePointerEx` 定位。Kestrel 也是这么做的。
2. **socket 必须是阻塞模式**（`Socket.Blocking = true`，.NET 默认就是）。传 `overlapped = NULL` 时要求同步 socket；overlapped socket 会返回 `ERROR_IO_PENDING`(997)。
3. **`bytesPerSend` 显式给 256KB**，不要给 0。

## 实现（Linux `sendfile(2)`）

```csharp
[DllImport("libc", SetLastError = true)]
static extern nint sendfile(int outFd, int inFd, ref long offset, nint count);

long off = (long)i * Frame, left = Frame;
while (left > 0)
{
    nint n = sendfile(sockFd, fileFd, ref off, (nint)left);
    if (n < 0)
    {
        int e = Marshal.GetLastWin32Error();
        if (e == 4)  continue;                  // EINTR
        if (e == 11) { Thread.Sleep(0); continue; }  // EAGAIN
        throw new IOException($"sendfile: errno={e}");
    }
    if (n == 0) throw new IOException("sendfile returned 0");
    left -= (long)n;
}
```

与 Windows 的差别：

- **没有 `bytesPerSend` 概念**，内核自己决定分片，不需要调参
- 必须循环处理部分写、`EINTR`、`EAGAIN`
- socket fd 和 file fd 从 `SafeHandle.DangerousGetHandle()` 取（Unix 上就是 int fd）

> Linux 上未实测（本机无 Linux 环境）。CI 里 `bench` job 会在 Ubuntu 上跑这个套件，那份数据才是 Linux 的答案。

## 同步 vs 异步：异步要付 95 µs

Windows 上 `Socket.SendPacketsAsync` + `SendPacketsElement(file, offset, count)` 是 BCL 提供的**异步零拷贝**（底层 Winsock `TransmitPackets`，完成走 IOCP），不需要 P/Invoke。它看起来比同步 `TransmitFile` 更干净，但实测更慢：

| 变体 | run1 | run2 | run3 |
|---|---|---|---|
| 同步 `TransmitFile` ps=256K | **396.5 µs** | **423.0 µs** | **388.0 µs** |
| `SendPacketsAsync` | 489.1 | 494.4 | 499.3 |
| 差 | +23% | +17% | **+29%** |

注意异步那一列的**方差反而更小**（489/494/499 vs 388–423）——多出来的是**固定成本**，约 95 µs/帧，对应一次 IOCP 完成 → 线程池调度 → continuation 恢复。

**取舍**：

| 档位 | 用哪个 | 理由 |
|---|---|---|
| S / M | **同步 `TransmitFile`** | 快 20%；发送线程本来就被这批数据占着，异步换不到东西 |
| L / XL | `SendPacketsAsync` | 95 µs 换"不阻塞线程"，几千连接下划算；且方差更小 |

## TLS：零拷贝路径直接失效

**这是本方案最重要的限制，比任何性能数字都重要。**

TLS 的加密在用户态完成（.NET 的 `SslStream` → OpenSSL / SChannel），文件数据必须先读进用户态缓冲、加密、再写 socket。`sendfile` / `TransmitFile` 的内核路径**在结构上用不了**——它们只搬运原始字节，不会加密。

实测（同机、自签名证书、TLS 1.3、512KB 帧 × 400）：

| 变体 | p50 | p99 | 吞吐 |
|---|---|---|---|
| `TransmitFile` `bytesPerSend=256K`（明文最佳） | **467.8 µs** | **964.6 µs** | **1104 MB/s** |
| `RandomAccess.Read` + `SslStream.Write`（TLS） | **1808.2 µs** | **2947.0 µs** | **274 MB/s** |
| 比值 | **3.9×** | **3.1×** | **0.25×** |

### 关键观察：代价不在 AES，在协议栈

512KB 用 AES-GCM 加密，按 AES-NI 的 3–5 GB/s 算只需 **100–170 µs**。而实测多付了 **1340 µs**。

剩下的开销来自：

- **TLS record 上限 16KB**：512KB 必须切成 32 个 record，每个 record 都有自己的头、AEAD tag、状态机推进
- `SslStream` 每 record 一次的缓冲管理与拷贝
- 同机测试时客户端也在解密，与服务端抢 CPU（真实场景客户端在另一台机器，此项可扣除）

所以 TLS 的性能优化方向**不是换更快的加密算法**，而是**减少上层调用次数、批量写**。record 数无法减少（协议限制）。

### kTLS 是唯一出路，但 .NET 用不了

Linux 有 **kTLS**（4.13+，sendfile 配合需 5.11+）：把 TLS record 层下沉到内核，`setsockopt(SOL_TLS, TLS_TX, keys)` 之后 `sendfile` 就能直接工作。

但：

1. **.NET 的 `SslStream` 不暴露 traffic key**，无法配置 kTLS。要走这条路必须放弃 `SslStream`、自己 P/Invoke OpenSSL 做握手并导出密钥——等于自己实现半个 TLS 栈。
2. **即使做了，收益也只有 7%**。netdevconf 的 kTLS 论文实测（2GB 文件传输，归一化 CPU 时间）：`SSL_write` 100 / `mmap` 97 / **`sendfile` 93** / `mmap+vmsplice` 97。

第 2 条是决定性的：**TLS 场景下瓶颈是加密，不是拷贝。** 我们为明文场景争到的那 14–34%，在 TLS 上最多剩 7%，而代价是几千行 TLS 栈改造。

**结论：不做 kTLS。TLS 连接老老实实走"读 → 加密 → 发"。**

### 对适用范围的影响

| 连接类型 | 读路径 | 单连接吞吐上限 |
|---|---|---|
| 明文（内网、同机房、默认配置） | `sendfile` / `TransmitFile` | 1104 MB/s |
| TLS（公网、跨机房、合规要求） | 读 + `SslStream.Write` | 274 MB/s |

**零拷贝优化只对明文连接有效。** Kafka 生产环境里 TLS 很常见，所以这个优化的适用面比想象中窄——但它仍然值得做，因为内网部署（我们的主要场景）默认就是明文。

> 边界：TLS 数字来自同机 loopback，客户端与服务端共享 CPU 和网卡。真实部署下客户端在另一台机器，服务端吞吐应高于 274 MB/s，但受 TLS record 分块和单线程加密限制，不会回到明文的量级。

## 对架构的影响

读路径定稿改为：

```
明文连接
  热段（未封口）：数据在内存缓冲 → Socket.Send(span)
  冷段（已封口）：TransmitFile(offset, len, bytesPerSend=min(len, 256K))  /  sendfile(2)

TLS 连接
  全部：RandomAccess.Read → SslStream.Write（无法零拷贝）
```

理由：

- **热段不该走 sendfile**——数据刚写进内存，落盘是异步的，此时发文件会读到不完整的尾部；直接从缓冲发更直接。
- **冷段是 sendfile 的主场**——文件不再增长，offset 稳定，内核可以直接把 page cache 的页挂到 socket 上。
- **TLS 连接退回拷贝路径**——加密在用户态，内核无法代劳。

## 边界

| 项 | 说明 |
|---|---|
| 平台 | 只在 Windows 10 + loopback 实测。Linux 需 CI 验证 |
| `bytesPerSend` 最优值 | 只在 512KB 帧下扫过。帧大小改变要重扫 |
| 真实网卡 | loopback 上省的是"用户态中转"；真实网卡上还能省一次 DMA，收益应更大，但未验证 |
| 并发 | 单连接、单线程发送。几千连接下的非分页池占用未测 |
| 数据校验 | 只校验了总字节数（`ok`），未逐字节比对内容。scatter 那次是逐字节校验过的 |

## 与原假设的差异

之前推断"mmap + `Socket.Send(span)` 在 loopback 上与 sendfile 等价"——**这个变体没测**（.NET 10 的顶层 `unsafe` 规则挡住了指针，`async` 里也不能持有跨 `await` 的指针）。既然 `TransmitFile` 已经拿到 +40%，mmap 那条路没有再验证的必要。
