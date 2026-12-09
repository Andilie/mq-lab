# Tsavorite 里有没有 Log？有，而且 Garnet 的 AOF 在用

> 结论先说：**有 `TsavoriteLog`，是 FASTER Log 的现代化分支，不是只有 KV。**
> 但它不带 Kafka 语义：没有按 offset 的稀疏索引、没有 `(handle,filePos,length)` 零拷贝读、没有 ISR/HW/leaderEpoch、没有消费组。

> ⚠️ **2026-12-08 补测后修正（重要）**：本文下面 §1–§5 里关于"获取方式"与"性能预期"的两条判断都不准确：
> ① **不需要 vendor 源码**——`Tsavorite.core.dll` 随 `Microsoft.Garnet` NuGet 一起发布（2.2.14 实测，包内 `lib/net10.0/Tsavorite.core.dll`），`PackageReference` 即可；
> ② **"性能同量级"只是 p50 意义上的**：同一次运行里它的持续吞吐比 FASTER 低 2.4–3×，且 Garnet 自己的 AOF 默认配置（每 op 提交）是最慢的一档。实测见 §6。

## 1. 源码事实

Garnet 仓库路径：`libs/storage/Tsavorite/cs/src/core/TsavoriteLog/`，15 个文件、约 310 KB：

| 文件 | 作用 |
|---|---|
| `TsavoriteLog.cs`（166 KB） | 主实现，`public sealed partial class TsavoriteLog : IDisposable` |
| `TsavoriteLog.Chunked.cs` | 大记录分块（>1 MB 走 chunk record） |
| `TsavoriteLog.ClearAboveTail.cs` | 清理 tail 以上区域 |
| `TsavoriteLogScanIterator.cs` / `ScanSingleIterator.cs` | 扫描迭代器 |
| `TsavoriteLogSettings.cs` | page / memory / segment / checksum / AutoCommit / FastCommitMode |
| `LogCommitPolicy.cs` | 提交策略 |
| `TsavoriteLogRecoveryInfo.cs` | 恢复元数据 |

命名空间 `Tsavorite.core`，公开 API 与 FASTER Log 基本一一对应：

```csharp
public long Enqueue(ReadOnlySpan<byte> entry);
public long Enqueue(IReadOnlySpanBatch batch);
public bool TryEnqueue(ReadOnlySpan<byte> entry, out long logicalAddress);
public void Commit(bool spinWait = false, byte[] cookie = null);
public ValueTask CommitAsync(...);
public bool CommitStrongly(out long commitTail, out long actualCommitNum, ...);
public TsavoriteLogScanIterator Scan(long begin, long end, bool scanUncommitted = false, ...);
public TsavoriteLogScanSingleIterator ScanSingle(...);
public void TruncateUntil(long untilAddress);
```

## 2. 相比 FASTER Log 多了什么

| 能力 | FASTER Log 2.6.5 | TsavoriteLog |
|---|---|---|
| 大记录 | 单条不能超过 page | **Chunked**：>1 MB 拆 chunk record |
| 强提交 | `Commit(spinWait)` | **`CommitStrongly`**，返回 commitTail / commitNum |
| 单条扫描 | `Scan` | 增加 `ScanSingle` |
| 清理 tail 以上 | 无 | `ClearAboveTail` |
| epoch | 内部固定 | 可注入 `LightEpoch` |
| 安全 tail | `SafeTailAddress` | 同有，且带 in-flight slot 计算 |
| 包形态 | `Microsoft.FASTER.Core` NuGet | **没有 NuGet**，源码项目，需 vendor |

## 3. Garnet AOF 怎么用它

`libs/server/AOF/` 不是直接裸用 `TsavoriteLog`，而是在上面搭了一层：

- `GarnetLog`：统一 single-log / sharded-log，管理 recovery、commit、truncate、scan
- `SingleLog` / `ShardedLog`：包一个或多个 `TsavoriteLog`
- `AofAddress`、`AofHeader`、`AofChunkHeader`：自定义记录格式
- `AofProcessor`、`ReplayCoordinator`：回放与恢复
- `AofBackpressure`：写入背压

也就是说：**TsavoriteLog 提供“页/段/commit/scan”，Garnet 自己在上面补“地址、格式、分片、回放、背压”。** 这正好说明它不带业务语义。

## 4. 对我们意味着什么

**它解决不了的，和 FASTER Log 一样：**

- 没有按 offset 随机读的**稀疏索引**
- 没有 `(handle, filePos, length)` 的**零拷贝读接口**
- 没有 **ISR / HW / leaderEpoch / term fencing**
- 没有 consumer group / rebalance / retention by bytes-time

**它比 FASTER Log 强的地方：**

- 仍在活跃维护（Garnet 主仓库）
- 大记录 chunk、强提交、分片日志、背压都已被 Garnet AOF 生产使用
- 如果我们要用，至少不是“停维护的仓库”

**代价（2026-12-08 修正后）：**

- ~~没有 NuGet，必须 vendor 源码~~ → **错**。`Tsavorite.core.dll` 随 `Microsoft.Garnet` 2.2.14 发布，`PackageReference` 直接可用
- API 仍在 `Tsavorite.core`，与 FASTER 同源，迁移不是零成本
- ~~性能预期同量级，选它之前必须补测~~ → **已补测**，见 §6：p50 同量级，**持续吞吐低 2.4–3×**

## 5. 修正之前的判断

上一轮我说“Tsavorite 是 KV 存储引擎，不是 log”，这句话**不准确**。准确说法是：

> Tsavorite 同时提供 `TsavoriteKV` 和 `TsavoriteLog`；Garnet 的缓存用 KV，Garnet 的 AOF 用 Log。

所以“Garnet/Tsavorite 不能当日志用”是错的；正确的限制是：**它只给日志原语，不给 Kafka 语义。**

## 6. 同口径跑分（2026-12-08）

**获取与版本**：`PackageReference Microsoft.Garnet 2.2.14`（2026-11-23 发布，当前最新；Tsavorite 无独立版本号，跟 Garnet 走）。套件在 `src/dotnet/benchmark/storebench/Suites.Tsavorite.cs`，数据在 `results/storebench-results-tsl-garnetcfg/`、`-tsl-b16/`、`-tsl-vs-flog-r2/`。

### 6.1 Garnet 的 AOF 到底怎么配

`GarnetServerOptions.GetAofSettings()` 里逐字是这样（这是"官方配置"，不是 FASTER 那套）：

| 字段 | Garnet AOF 的值 | `TsavoriteLogSettings` 自身默认 |
|---|---|---|
| `PageSizeBits` | `AofPageSizeBits()` → 默认 **32m** | 4m |
| `MemorySizeBits` | `AofMemorySizeBits()` → 默认 **128m** | 8m |
| `SegmentSizeBits` | `AofSegmentSizeBits()` → 默认 **1g** | 1g |
| `FastCommitMode` | **true** | false |
| `AutoCommit` | `AofAutoCommit`（`CommitFrequencyMs == 0` → **true**，即每 op 提交） | false |
| `MutableFraction` | **0.9** | 0 |
| `TryRecoverLatest` | **false**（恢复由 Garnet 自己做） | true |
| `LogChecksum` | 不赋值 → **None** | None |
| `LogCommitManager` | `DeviceLogCommitCheckpointManager(removeOutdated: true)` | null |

**关键**：`CommitFrequencyMs` 默认 0 = "issue an immediate commit per operation"；`-1` 才是手动提交。

### 6.2 数字（100k × 1KB，16KB 批，3 轮中位数，G 盘）

| 变体 | 吞吐 万条/s | MB/s | p50 | p99 |
|---|---:|---:|---:|---:|
| **Garnet AOF 官方配置**（32m/128m/1g + FastCommit + 每 op 提交） | 41.97 | 410 | 1,425 ns | 21.8 µs |
| 同尺寸 + 手动提交（每 1000 条） | 48.68 | 475 | 525 ns | 3.36 µs |
| Tsavorite 自身默认（4m/8m/1g） | 50.97 | 498 | **87.5 ns** | 1.56 µs |
| 复开恢复（10 万条） | — | — | 8.23 ms | — |

同一批运行里的对照：自研最佳实践段 **115.1 万 / 1124 MB/s / 750 ns**；FASTER 默认 **126.8 万 / 1239 MB/s / 62.5 ns**（见 `storage-3way-bench.md`）。

### 6.3 三个读数

1. **Garnet 的默认 AOF 配置是 Tsavorite 最慢的一档**：每 op 提交把 p50 从 87.5 ns 拉到 1,425 ns（16×），吞吐 51.0 万 → 42.0 万。要用它，第一件事是改 `--aof-commit-freq`，不是调页大小。
2. **三种配置都落在 42–51 万条/s**：比自研段（115 万）慢 2.3–2.7×，比同轮 FASTER（127 万）慢约 3×。p50 兑现率 4.5%（`1/87.5ns` = 1142 万 vs 实测 51 万），与 FASTER 的 3–8% 同级——两者都被页刷盘支配，p50 只代表"写进内存"。
3. **恢复是它唯一明确更好的地方**：8.23 ms（FASTER 9.5 ms）。另外 `32m/128m` 配置下 `B_per_op ≈ 1.5 KB` 看着吓人，但 `gen2=0`——那是 128 MB AOF 缓冲一次性分配记进了计时窗口（128 MB ÷ 10 万 ≈ 1.34 KB/条），不是每条日志产生垃圾。

### 6.4 更新后的判断

- **性能**：`p50` 与 FASTER 同级甚至更好，**持续吞吐明显更低**（2.4–3×），且默认配置自带最慢的提交策略。作为"替换 FASTER 换活跃维护"的选项，代价是吞吐。
- **能力**：`TsavoriteLog` 只给原语；Garnet 在它上面另写了 `AofBackpressure`、`ShardedLog`、`ReadConsistencyManager`、`AofHeader`（逐条 header）、`AofProcessor` 回放——**那层才是把原语变成业务语义的地方**，而这层正是我们要自己写的 ISR/索引/零拷贝读，一行都省不掉。
- **决策不变**：v1 不引入；如果哪天改用"Garnet 全家桶"（连 AOF 回放、分片日志、背压一起接），那时 TsavoriteLog 才有意义——但那就不是"换个存储引擎"，是"换掉半个 broker"。
